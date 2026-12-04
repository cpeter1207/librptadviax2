//! Prepared listener storage, owned only by the reserved control transaction.

use super::*;
use crate::formats::FormatCatalog;

/// Fully allocated replacement; unchanged numeric admission needs no replacement lifetime.
pub(crate) struct PreparedConfiguration {
    accounts: Vec<Arc<Account>>,
    numeric: Option<(Vec<String>, Arc<Life>)>,
    catalogs: Option<NumericCatalogs>,
}

pub(crate) type NumericCatalog = (String, String, Arc<FormatCatalog>);

#[derive(Default)]
pub(crate) struct NumericCatalogs(Vec<NumericCatalog>);

impl NumericCatalogs {
    pub(crate) fn new(
        mut rows: Vec<NumericCatalog>,
        local_nodes: &[String],
    ) -> Result<Self, AccountError> {
        for (local, remote, _) in &rows {
            if local.is_empty() && remote.is_empty() {
                continue;
            }
            if !local_nodes.contains(local)
                || remote.is_empty()
                || !remote.bytes().all(|byte| byte.is_ascii_digit())
            {
                return Err(AccountError::InvalidOptions);
            }
        }
        rows.sort_unstable_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        if rows
            .windows(2)
            .any(|rows| (&rows[0].0, &rows[0].1) == (&rows[1].0, &rows[1].1))
        {
            return Err(AccountError::InvalidOptions);
        }
        Ok(Self(rows))
    }

    pub(super) fn get(&self, local: &str, remote: &str) -> Option<&Arc<FormatCatalog>> {
        self.0
            .binary_search_by(|row| (row.0.as_str(), row.1.as_str()).cmp(&(local, remote)))
            .ok()
            .map(|index| &self.0[index].2)
            .or_else(|| {
                self.0
                    .first()
                    .filter(|row| row.0.is_empty())
                    .map(|row| &row.2)
            })
    }

    pub(super) fn retained_for(&self, local_nodes: &[String]) -> Option<Self> {
        let keep = |row: &NumericCatalog| row.0.is_empty() || local_nodes.contains(&row.0);
        self.0
            .iter()
            .any(|row| !keep(row))
            .then(|| Self(self.0.iter().filter(|row| keep(row)).cloned().collect()))
    }
}

impl InboundIaxListener {
    /// Copy/validate first; a failure never changes account, numeric or call admission.
    pub(crate) fn prepare_configuration(
        &self,
        local_nodes: Vec<String>,
        configs: Vec<AccountConfig>,
        catalogs: Option<NumericCatalogs>,
    ) -> Result<PreparedConfiguration, AccountError> {
        self.validate_accounts(&configs)?;
        if !local_nodes.is_empty() && !valid_local_nodes(&local_nodes) {
            return Err(AccountError::InvalidOptions);
        }
        let accounts = self.prepare_accounts(configs.into_iter().map(Cow::Owned))?;
        let catalogs = catalogs.or_else(|| self.numeric_catalogs.retained_for(&local_nodes));
        let numeric = (self.local_nodes != local_nodes).then(|| (local_nodes, Life::new()));
        Ok(PreparedConfiguration {
            accounts,
            numeric,
            catalogs,
        })
    }

    /// Reserve only after the whole batch has completed all fallible preparation.
    pub(crate) fn reserve_configuration(&mut self) {
        self.configuration_reserved = true;
    }

    /// Commit or abort under all batch locks; this path cannot allocate or call foreign code.
    pub(crate) fn finish_configuration(&mut self, prepared: Option<&mut PreparedConfiguration>) {
        if let Some(prepared) = prepared {
            self.replace_accounts(std::mem::take(&mut prepared.accounts));
            if let Some((nodes, life)) = prepared.numeric.take() {
                self.legacy_admission.retire();
                self.legacy_admission = life;
                self.local_nodes = nodes;
            }
            if let Some(catalogs) = &mut prepared.catalogs {
                std::mem::swap(&mut self.numeric_catalogs, catalogs);
            }
        }
        self.configuration_reserved = false;
    }
}

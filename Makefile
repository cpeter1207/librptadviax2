.DEFAULT_GOAL := all

CARGO ?= cargo
CC ?= cc
READELF ?= readelf
PYTHON ?= python3
DOXYGEN ?= doxygen
CPPCHECK ?= cppcheck
CARGO_TARGET_DIR ?= target
PACKAGE := librptadviax2
CRATE := rptadviax2
VERSION ?= $(shell dpkg-parsechangelog -S Version | sed 's/-[0-9]*$$//' | tr '~' '-')
PACKAGE_VERSION ?= $(VERSION)
SOVERSION := 2
PREFIX ?= /usr
LIBDIR ?= $(PREFIX)/lib
DESTDIR ?=
LIBRARY_BASENAME := lib$(CRATE)
TARGET_LIBRARY := $(CARGO_TARGET_DIR)/release/$(LIBRARY_BASENAME).so
LIBRARY_VERSIONED := build/$(LIBRARY_BASENAME).so.$(SOVERSION).$(PACKAGE_VERSION)
LIBRARY_SONAME := build/$(LIBRARY_BASENAME).so.$(SOVERSION)
LIBRARY_LINK := build/$(LIBRARY_BASENAME).so
HEADER := include/rptadv_iax2_client.h
RUST_SOURCES := $(shell find src tests -name '*.rs' -type f)
PC_TEMPLATE := rptadv_iax2.pc.in
PC_FILE := build/rptadv_iax2.pc
SMOKE_SOURCE := tests/abi_header_smoke.c
SMOKE_BINARY := build/abi-header-smoke
LISTENER_FIXTURE := build/provider-listener-fixture
DEBIAN_VERSION = $(shell dpkg-parsechangelog -S Version)
DEBIAN_ARCH = $(shell dpkg-architecture -qDEB_HOST_ARCH)
DEBIAN_MULTIARCH = $(shell dpkg-architecture -qDEB_HOST_MULTIARCH)
DEBIAN_RUNTIME_DEB := build/librptadv-iax2-client2_$(DEBIAN_VERSION)_$(DEBIAN_ARCH).deb
DEBIAN_DEV_DEB := build/librptadv-iax2-client-dev_$(DEBIAN_VERSION)_$(DEBIAN_ARCH).deb
STAGE := build/stage
RPTADV_CODEC_INCLUDE ?= /usr/include/rptadv-codec
CPPFLAGS += -I$(RPTADV_CODEC_INCLUDE)

SONAME_RUSTFLAGS = $(RUSTFLAGS) -C link-arg=-Wl,-soname,$(LIBRARY_BASENAME).so.$(SOVERSION)

.PHONY: python-tests native-smoke coverage-generate coverage-verify
.PHONY: all quality lint static-analysis docs rustdoc test coverage coverage-ffi-check platform-verify provider-interop-check install install-check package-check debian-package-check release-packages dist clean FORCE

all: $(LIBRARY_VERSIONED) $(LIBRARY_SONAME) $(LIBRARY_LINK)

build:
	mkdir -p $@

$(TARGET_LIBRARY): Cargo.toml Cargo.lock build.rs $(HEADER) $(RUST_SOURCES)
	RUSTFLAGS="$(SONAME_RUSTFLAGS)" CARGO_TARGET_DIR=$(CARGO_TARGET_DIR) $(CARGO) build --release --locked

$(LIBRARY_VERSIONED): $(TARGET_LIBRARY) | build
	cp $(TARGET_LIBRARY) $@
	$(READELF) -d $@ | grep -F '$(LIBRARY_BASENAME).so.$(SOVERSION)'
	! $(READELF) -d $@ | grep -E 'libasterisk|res_usbradio|libasound|libportaudio'

$(LIBRARY_SONAME): $(LIBRARY_VERSIONED)
	ln -sf $(notdir $<) $@

$(LIBRARY_LINK): $(LIBRARY_SONAME)
	ln -sf $(notdir $<) $@

$(PC_FILE): $(PC_TEMPLATE) FORCE | build
	sed -e 's|@PREFIX@|$(PREFIX)|' -e 's|@LIBDIR@|$(LIBDIR)|' \
		-e 's|@VERSION@|$(PACKAGE_VERSION)|' -e 's|@ABI_VERSION@|$(SOVERSION)|' $< > $@

# test_install.py runs install-check, including the staged C ABI smoke.
python-tests: all
	$(PYTHON) -B -m unittest discover -s tests -p 'test_*.py'

native-smoke: $(SMOKE_BINARY)
	LD_LIBRARY_PATH="$(CURDIR)/build:$${LD_LIBRARY_PATH}" ./$(SMOKE_BINARY)

test: python-tests
	$(CARGO) test --all-targets --locked
	$(MAKE) native-smoke

# A clean local or coverage-only checkout can still measure independently.
# The shared platform job must fail closed on absent or stale evidence.
coverage:
	@if test -e build/coverage || test -n "$(filter shared-quality:local,$(QUALITY_IMAGE) $(RPTADV_QUALITY_IMAGE))"; then \
		$(MAKE) coverage-verify; \
	else \
		$(MAKE) coverage-generate; \
	fi

coverage-generate:
	CARGO="$(CARGO)" sh tests/coverage.sh

coverage-verify:
	test ! -e build/coverage/platform-incomplete
	CARGO="$(CARGO)" sh tests/coverage.sh verify

coverage-ffi-check:
	$(CC) -std=c11 -Wall -Wextra -Werror -Iinclude $(CPPFLAGS) $(SMOKE_SOURCE) \
		-Lbuild/coverage/ffi -l$(CRATE) -Wl,-rpath,'$$ORIGIN' -o build/coverage/ffi/abi-header-smoke
	$(CC) -std=c11 -Wall -Wextra -Werror -Iinclude $(CPPFLAGS) tests/provider_listener_fixture.c \
		-Lbuild/coverage/ffi -l$(CRATE) -Wl,-rpath,'$$ORIGIN' -ldl -o build/coverage/ffi/provider-listener-fixture
	./build/coverage/ffi/abi-header-smoke
	$(PYTHON) tests/provider_interop.py $(abspath build/coverage/ffi/abi-header-smoke) \
		$(abspath build/coverage/ffi/provider-listener-fixture)

# Only the nested package build skips its duplicate test target. Direct
# package-check and ordinary Debian builds retain their default test suite.
platform-verify:
ifeq ($(DEBIAN_ARCH),amd64)
	mkdir -p build/coverage
	rm -f build/coverage/native-evidence.json
	touch build/coverage/platform-incomplete
	$(MAKE) python-tests
	$(MAKE) native-smoke
	$(MAKE) coverage-generate
else
	$(MAKE) test
endif
	$(MAKE) provider-interop-check
	$(MAKE) DEB_BUILD_OPTIONS="$(DEB_BUILD_OPTIONS) nocheck" package-check
ifeq ($(DEBIAN_ARCH),amd64)
	rm -f build/coverage/platform-incomplete
endif

# Independent test provider only; the installed library never loads Asterisk.
provider-interop-check: $(SMOKE_BINARY) $(LISTENER_FIXTURE)
	LD_LIBRARY_PATH="$(CURDIR)/build:$${LD_LIBRARY_PATH}" $(PYTHON) tests/provider_interop.py $(abspath $(SMOKE_BINARY)) $(abspath $(LISTENER_FIXTURE))

quality: lint static-analysis docs

lint:
	$(CARGO) fmt --all -- --check
	ruff format --check tests
	ruff check tests

static-analysis:
	$(CARGO) clippy --all-targets -- -D warnings
	$(CPPCHECK) --force --enable=warning,style,performance,portability --error-exitcode=1 \
		--check-level=exhaustive --std=c11 -Iinclude $(CPPFLAGS) $(wildcard tests/*.c)

docs: rustdoc | build
	$(DOXYGEN) Doxyfile
	test ! -s build/doxygen-warnings.log

rustdoc:
	RUSTDOCFLAGS="-D warnings" $(CARGO) doc --no-deps --locked

$(SMOKE_BINARY): $(SMOKE_SOURCE) $(HEADER) $(RPTADV_CODEC_INCLUDE)/rptadv_codec.h $(LIBRARY_LINK) | build
	$(CC) -std=c11 -Wall -Wextra -Werror -Iinclude $(CPPFLAGS) $< -Lbuild \
		-l$(CRATE) -Wl,-rpath,'$$ORIGIN' -o $@

$(LISTENER_FIXTURE): tests/provider_listener_fixture.c $(HEADER) $(RPTADV_CODEC_INCLUDE)/rptadv_codec.h $(LIBRARY_LINK) | build
	$(CC) -std=c11 -Wall -Wextra -Werror -Iinclude $(CPPFLAGS) $< -Lbuild \
		-l$(CRATE) -Wl,-rpath,'$$ORIGIN' -ldl -o $@

install: all $(PC_FILE)
	install -d $(DESTDIR)$(LIBDIR) $(DESTDIR)$(PREFIX)/include/rptadv_iax2 \
		$(DESTDIR)$(LIBDIR)/pkgconfig
	install -m 0755 $(LIBRARY_VERSIONED) $(DESTDIR)$(LIBDIR)/
	ln -sf $(notdir $(LIBRARY_VERSIONED)) $(DESTDIR)$(LIBDIR)/$(notdir $(LIBRARY_SONAME))
	ln -sf $(notdir $(LIBRARY_SONAME)) $(DESTDIR)$(LIBDIR)/$(notdir $(LIBRARY_LINK))
	install -m 0644 $(HEADER) $(DESTDIR)$(PREFIX)/include/rptadv_iax2/
	install -m 0644 $(PC_FILE) $(DESTDIR)$(LIBDIR)/pkgconfig/

install-check: all
	rm -rf $(STAGE)
	$(MAKE) DESTDIR=$(CURDIR)/$(STAGE) PREFIX=/usr LIBDIR=/usr/lib/$(DEBIAN_MULTIARCH) install
	test -f $(STAGE)/usr/lib/$(DEBIAN_MULTIARCH)/$(notdir $(LIBRARY_VERSIONED))
	test -L $(STAGE)/usr/lib/$(DEBIAN_MULTIARCH)/$(notdir $(LIBRARY_SONAME))
	test -L $(STAGE)/usr/lib/$(DEBIAN_MULTIARCH)/$(notdir $(LIBRARY_LINK))
	test -f $(STAGE)/usr/include/rptadv_iax2/$(notdir $(HEADER))
	test ! -e $(STAGE)/usr/lib/$(DEBIAN_MULTIARCH)/$(LIBRARY_BASENAME).a
	$(READELF) -d $(STAGE)/usr/lib/$(DEBIAN_MULTIARCH)/$(notdir $(LIBRARY_VERSIONED)) | grep -F '$(LIBRARY_BASENAME).so.$(SOVERSION)'
	$(CC) -std=c11 -Wall -Wextra -Werror -I$(STAGE)/usr/include/rptadv_iax2 $(CPPFLAGS) $(SMOKE_SOURCE) \
		-L$(STAGE)/usr/lib/$(DEBIAN_MULTIARCH) -l$(CRATE) \
		-Wl,-rpath,$(CURDIR)/$(STAGE)/usr/lib/$(DEBIAN_MULTIARCH) -o $(STAGE)/abi-header-smoke
	LD_LIBRARY_PATH="$(CURDIR)/$(STAGE)/usr/lib/$(DEBIAN_MULTIARCH):$${LD_LIBRARY_PATH}" $(STAGE)/abi-header-smoke

package-check:
	rm -rf build/package-source
	mkdir -p build/package-source
	tar --exclude='./.git' --exclude='./.work' --exclude='./.work-target' --exclude='./build' --exclude='./target' -cf - . | \
		tar -xf - -C build/package-source
	chmod 0755 build/package-source/debian/rules
	cd build/package-source && dpkg-buildpackage -us -uc -b
	test -f $(DEBIAN_RUNTIME_DEB)
	test -f $(DEBIAN_DEV_DEB)
	rm -rf build/package-stage
	mkdir -p build/package-stage
	dpkg-deb --extract $(DEBIAN_RUNTIME_DEB) build/package-stage
	dpkg-deb --extract $(DEBIAN_DEV_DEB) build/package-stage
	test -f build/package-stage/usr/lib/$(DEBIAN_MULTIARCH)/$(notdir $(LIBRARY_VERSIONED))
	test -L build/package-stage/usr/lib/$(DEBIAN_MULTIARCH)/$(notdir $(LIBRARY_SONAME))
	test -L build/package-stage/usr/lib/$(DEBIAN_MULTIARCH)/$(notdir $(LIBRARY_LINK))
	test -f build/package-stage/usr/include/rptadv_iax2/$(notdir $(HEADER))
	$(READELF) -d build/package-stage/usr/lib/$(DEBIAN_MULTIARCH)/$(notdir $(LIBRARY_VERSIONED)) | grep -F '$(LIBRARY_BASENAME).so.$(SOVERSION)'
	$(CC) -std=c11 -Wall -Wextra -Werror -Ibuild/package-stage/usr/include/rptadv_iax2 $(CPPFLAGS) $(SMOKE_SOURCE) \
		-Lbuild/package-stage/usr/lib/$(DEBIAN_MULTIARCH) -l$(CRATE) \
		-Wl,-rpath,$(CURDIR)/build/package-stage/usr/lib/$(DEBIAN_MULTIARCH) -o build/package-stage/abi-header-smoke
	LD_LIBRARY_PATH="$(CURDIR)/build/package-stage/usr/lib/$(DEBIAN_MULTIARCH):$${LD_LIBRARY_PATH}" build/package-stage/abi-header-smoke
	rm -rf build/package-source

debian-package-check: package-check

release-packages: package-check dist
	rm -rf build/debian-source
	mkdir -p build/debian-source
	cp $(DEBIAN_RUNTIME_DEB) $(DEBIAN_DEV_DEB) build/debian-source/

dist:
	mkdir -p build
	git -c safe.directory=$(CURDIR) archive --format=tar --prefix=$(PACKAGE)-$(VERSION)/ HEAD | gzip -n > build/$(PACKAGE)-$(VERSION).tar.gz

clean:
	rm -rf build $(CARGO_TARGET_DIR)

FORCE:

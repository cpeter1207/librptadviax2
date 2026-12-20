"""The second quality container must only accept exact measurement evidence."""

import io
import os
import sys
import tempfile
import unittest
from contextlib import chdir, redirect_stdout
from pathlib import Path
from unittest.mock import patch

import coverage_stamp


class CoverageStampTests(unittest.TestCase):
    def setUp(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(chdir(root))
        env = {
            "QUALITY_IMAGE": "shared-quality:local",
            "RPTADV_CODEC_DIR": "codecs",
            "RPTADV_CODEC_INCLUDE": "sdk",
            "RPTADV_CODEC_BACKEND_LIBDIR": "backends",
            "RUSTFLAGS": "-C debuginfo=2",
        }
        self.enterContext(patch.dict(os.environ, env, clear=True))

        # Use the real hashing and module discovery against disposable files.
        def local_path(name):
            return Path("usr/lib") if name == "/usr/lib" else Path(name)

        self.enterContext(patch.object(coverage_stamp, "Path", local_path))
        self.enterContext(
            patch.object(coverage_stamp.shutil, "which", return_value="asterisk")
        )
        paths = [
            *map(Path, coverage_stamp.FILES),
            Path("src/lib.rs"),
            Path("sdk/rptadv_codec.h"),
            Path("codecs/librptadv_codec_g711.so"),
            Path("codecs/librptadv_codec_g711.so.1"),
            Path("codecs/librptadv_codec_opus.so.1"),
            Path("codecs/librptadv_codec_pcm.so.1"),
            Path("codecs/librptadv_codec_ffmpeg.so.1"),
            Path("backends/libavcodec.so.1"),
            Path("usr/lib/native/rpt_advanced/librptadv_jitter_adapter.so.1"),
            Path("usr/lib/native/asterisk/modules/chan_iax2.so"),
            Path("asterisk"),
        ]
        paths.extend(Path("build/coverage") / name for name in coverage_stamp.OUTPUTS)
        for path in paths:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"original")

    def invoke(self, mode, *extra):
        args = ["coverage_stamp.py", mode, "nightly-2025-02-20", *extra]
        with patch.object(sys, "argv", args), redirect_stdout(io.StringIO()) as out:
            coverage_stamp.main()
            return out.getvalue().strip()

    def test_round_trip_and_missing_evidence(self):
        key = self.invoke("inputs")
        self.assertRegex(key, r"^[0-9a-f]{64}$")
        with self.assertRaisesRegex(SystemExit, "native-evidence.json"):
            self.invoke("verify")
        self.invoke("record", key)
        self.invoke("verify")
        os.environ["RPTADV_QUALITY_IMAGE"] = os.environ.pop("QUALITY_IMAGE")
        self.invoke("verify")

    def test_input_changed_during_measurement(self):
        key = self.invoke("inputs")
        Path("src/lib.rs").write_bytes(b"changed")
        with self.assertRaisesRegex(SystemExit, "inputs changed"):
            self.invoke("record", key)
        self.assertFalse(Path("build/coverage/native-evidence.json").exists())

    def test_verify_rejects_changes(self):
        self.invoke("record", self.invoke("inputs"))
        for name in (
            "src/lib.rs",
            "Cargo.lock",
            "sdk/rptadv_codec.h",
            "codecs/librptadv_codec_g711.so.1",
            "codecs/librptadv_codec_ffmpeg.so.1",
            "backends/libavcodec.so.1",
            "usr/lib/native/rpt_advanced/librptadv_jitter_adapter.so.1",
            "usr/lib/native/asterisk/modules/chan_iax2.so",
            "build/coverage/rust.json",
            "build/coverage/ffi/librptadviax2.so.2",
            "build/coverage/ffi/provider-listener-fixture",
        ):
            with self.subTest(name=name):
                path = Path(name)
                path.write_bytes(b"changed")
                try:
                    with self.assertRaisesRegex(SystemExit, "report changed"):
                        self.invoke("verify")
                finally:
                    path.write_bytes(b"original")
        for key in ("RUSTFLAGS", "QUALITY_IMAGE", "RPTADV_SOURCE_REVISION"):
            with (
                self.subTest(key=key),
                patch.dict(os.environ, {key: "changed"}),
                self.assertRaisesRegex(SystemExit, "report changed"),
            ):
                self.invoke("verify")
        self.invoke("verify")


if __name__ == "__main__":
    unittest.main()

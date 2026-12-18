from pathlib import Path

import pytest

from metasmith.bootstrap import _assert_real_relay


ELF_MAGIC = b"\x7fELF"
MACHO_MAGIC = b"\xcf\xfa\xed\xfe"


def _write(path: Path, magic: bytes, size: int):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "wb") as f:
        f.write(magic + b"\x00" * max(0, size - len(magic)))


class TestAssertRealRelay:
    def test_real_linux_binary_passes(self, tmp_path):
        p = tmp_path/"msm_relay.x86_64-linux"
        _write(p, ELF_MAGIC, 200_000)
        _assert_real_relay(p, "x86_64", "linux")

    def test_real_darwin_binary_passes(self, tmp_path):
        p = tmp_path/"msm_relay.arm64-darwin"
        _write(p, MACHO_MAGIC, 200_000)
        _assert_real_relay(p, "arm64", "darwin")

    def test_undersized_stub_raises(self, tmp_path):
        p = tmp_path/"msm_relay.arm64-darwin"
        _write(p, MACHO_MAGIC, 28)
        with pytest.raises(AssertionError, match="stub or is corrupted"):
            _assert_real_relay(p, "arm64", "darwin")

    def test_wrong_magic_raises(self, tmp_path):
        p = tmp_path/"msm_relay.arm64-darwin"
        _write(p, ELF_MAGIC, 200_000)
        with pytest.raises(AssertionError, match="stub or is corrupted"):
            _assert_real_relay(p, "arm64", "darwin")

    def test_missing_source_raises_clearly(self, tmp_path):
        p = tmp_path/"msm_relay.arm64-darwin"
        with pytest.raises(AssertionError, match="not found in image"):
            _assert_real_relay(p, "arm64", "darwin")

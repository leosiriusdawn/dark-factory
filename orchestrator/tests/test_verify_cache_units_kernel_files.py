"""Which files are the kernel's, and what of their content a recording stores
(``verify_cache.units.kernel_files``): the /proc and /sys rows of A8.4 in
plans/verify-result-cache-prd-a8-recorded-runs.md. Literal text only: nothing of the host is read.
"""
from __future__ import annotations

import pytest

from orchestrator.verify_cache.units.kernel_files import is_kernel_file, what_lasts

_CPUINFO = b'''\
processor\t: 0
model name\t: AMD Ryzen 9 3950X 16-Core Processor
microcode\t: 0x8701034
cpu MHz\t\t: 3945.788
flags\t\t: fpu vme avx2
bogomips\t: 7000.22

processor\t: 1
model name\t: AMD Ryzen 9 3950X 16-Core Processor
microcode\t: 0x8701034
cpu MHz\t\t: 2200.000
flags\t\t: fpu vme avx2
bogomips\t: 7000.22

'''

_MEMINFO = b'''\
MemTotal:       131802888 kB
MemFree:        24828136 kB
Cached:         47096732 kB
SwapTotal:      1875000300 kB
HugePages_Total:       4
HugePages_Free:        4
Hugepagesize:       2048 kB
DirectMap4k:    29651600 kB
'''

_NODE_MEMINFO = b'''\
Node 0 MemTotal:       131802888 kB
Node 0 MemFree:        24828936 kB
Node 0 HugePages_Total:     4
Node 0 HugePages_Free:      4
'''

_CPUINFO_PATH = '/proc/cpuinfo'
_MEMINFO_PATH = '/proc/meminfo'
_NODE_PATHS = ('/sys/devices/system/node/node0/meminfo', '/sys/devices/system/node/node12/meminfo')


def _edited(content: bytes, old: bytes, new: bytes) -> bytes:
    assert old in content
    return content.replace(old, new)


class TestIsKernelFile:
    @pytest.mark.parametrize('path', ['/proc', '/sys', '/proc/cpuinfo', '/sys/devices/system/cpu/online'])
    def test_what_lies_at_or_beneath_proc_and_sys_is_the_kernels(self, path: str) -> None:
        assert is_kernel_file(path)

    @pytest.mark.parametrize('path', ['/proc-not', '/system/x', '/home/x/proc/a', 'proc/x'])
    def test_what_only_looks_like_it_is_not(self, path: str) -> None:
        assert not is_kernel_file(path)


class TestCpuinfo:
    def test_how_fast_the_processors_run_is_left_out(self) -> None:
        later = _edited(_edited(_CPUINFO, b'3945.788', b'2880.001'), b'7000.22', b'7000.52')

        assert what_lasts(_CPUINFO_PATH, later) == what_lasts(_CPUINFO_PATH, _CPUINFO)

    @pytest.mark.parametrize(('old', 'new'), [
        (b'3950X', b'5950X'), (b'avx2', b'avx2 avx512f'), (b'0x8701034', b'0x8701035'),
        (_CPUINFO[_CPUINFO.index(b'processor\t: 1'):], b''),
    ], ids=['model-name', 'flags', 'microcode', 'one-processor-fewer'])
    def test_what_the_processors_are_is_kept(self, old: bytes, new: bytes) -> None:
        assert what_lasts(_CPUINFO_PATH, _edited(_CPUINFO, old, new)) != what_lasts(_CPUINFO_PATH, _CPUINFO)


class TestMeminfo:
    @pytest.mark.parametrize('field', [b'MemFree:', b'Cached:', b'DirectMap4k:', b'HugePages_Free:'])
    def test_how_much_memory_is_in_use_is_left_out(self, field: bytes) -> None:
        later = _edited(_MEMINFO, field, field + b' 1')

        assert what_lasts(_MEMINFO_PATH, later) == what_lasts(_MEMINFO_PATH, _MEMINFO)

    @pytest.mark.parametrize('field', [b'MemTotal:', b'SwapTotal:', b'HugePages_Total:', b'Hugepagesize:'])
    def test_how_much_memory_there_is_is_kept(self, field: bytes) -> None:
        other = _edited(_MEMINFO, field, field + b' 1')

        assert what_lasts(_MEMINFO_PATH, other) != what_lasts(_MEMINFO_PATH, _MEMINFO)

    @pytest.mark.parametrize('path', _NODE_PATHS)
    def test_a_nodes_meminfo_keeps_and_leaves_out_the_same(self, path: str) -> None:
        stored = what_lasts(path, _NODE_MEMINFO)

        assert what_lasts(path, _edited(_NODE_MEMINFO, b'MemFree:', b'MemFree: 1')) == stored
        assert what_lasts(path, _edited(_NODE_MEMINFO, b'MemTotal:', b'MemTotal: 1')) != stored


class TestAnyOtherFile:
    @pytest.mark.parametrize('path', [
        '/sys/devices/system/cpu/online', '/home/x/cpuinfo', '/proc/version', '/sys/devices/system/node/node0/meminfo/x',
    ])
    @pytest.mark.parametrize('content', [b'0-31\n', _CPUINFO, _MEMINFO], ids=['a-line', 'cpuinfo', 'meminfo'])
    def test_its_content_is_stored_as_it_is(self, path: str, content: bytes) -> None:
        assert what_lasts(path, content) == content

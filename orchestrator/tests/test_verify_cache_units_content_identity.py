"""Content identity of a test program (plans/verify-result-cache-prd-a8-recorded-runs.md A8.4, leaf P):
the hash of its loaded sections without the build id and without debug sections.

Every image here is a small ELF64 file this module writes itself, laid out as a linker lays out a test
program: an interpreter, a GNU build-id note, code, an allocated debug section (rustc's
.debug_gdb_scripts), zero-filled data, and the non-allocated comment and debug sections.
"""
from __future__ import annotations

import struct
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from pathlib import Path

import pytest

from orchestrator.verify_cache.units import content_identity as ci

SHT_PROGBITS, SHT_STRTAB, SHT_NOTE, SHT_NOBITS = 1, 3, 7, 8
SHF_WRITE, SHF_ALLOC, SHF_EXECINSTR, SHF_MERGE, SHF_STRINGS = 0x1, 0x2, 0x4, 0x10, 0x20
NT_GNU_ABI_TAG, NT_GNU_BUILD_ID, NT_GNU_PROPERTY = 1, 3, 5
_HEADER = '16sHHIQQQIHHHHHH'
_SECTION = 'IIQQQQIIQQ'
_SHN_XINDEX = 0xFFFF


@dataclass(frozen=True)
class Section:
    name: str
    kind: int = SHT_PROGBITS
    flags: int = 0
    address: int = 0
    data: bytes = b''
    nobits_size: int = 0
    align: int = 1


def _note(owner: bytes, kind: int, descriptor: bytes, *, align: int = 4, order: str = '<') -> bytes:
    """One note as the gABI lays it out: the descriptor starts at the header and owner rounded up to
    *align*, and the note ends at the descriptor's end rounded up the same way."""
    head = struct.pack(f'{order}III', len(owner), len(descriptor), kind) + owner
    head += b'\0' * (-len(head) % align)
    return head + descriptor + b'\0' * (-(len(head) + len(descriptor)) % align)


def _program(
    *, build_id: bytes = b'\x01' * 20, text: bytes = b'\x90' * 32, text_address: int = 0x1000,
    gdb_scripts: bytes = b'\x01gdb_load_rust_pretty_printers.py\0', bss_size: int = 0x40,
    comment: bytes = b'rustc version 1.98.1\0', debug_info: bytes = b'session suffix a', property_note: bytes = b'\0' * 8,
    order: str = '<',
) -> list[Section]:
    return [
        Section('.interp', flags=SHF_ALLOC, address=0x2E0, data=b'/lib64/ld-linux-x86-64.so.2\0'),
        Section('.note.gnu.property', SHT_NOTE, SHF_ALLOC, 0x300,
                _note(b'GNU\0', NT_GNU_PROPERTY, property_note, align=8, order=order), align=8),
        Section('.note.gnu.build-id', SHT_NOTE, SHF_ALLOC, 0x320, _note(b'GNU\0', NT_GNU_BUILD_ID, build_id, order=order),
                align=4),
        Section('.text', flags=SHF_ALLOC | SHF_EXECINSTR, address=text_address, data=text, align=16),
        Section('.debug_gdb_scripts', flags=SHF_ALLOC | SHF_MERGE | SHF_STRINGS, address=0x2000, data=gdb_scripts),
        Section('.bss', SHT_NOBITS, SHF_WRITE | SHF_ALLOC, 0x3000, nobits_size=bss_size, align=8),
        Section('.comment', flags=SHF_MERGE | SHF_STRINGS, data=comment),
        Section('.debug_info', data=debug_info),
    ]


def _image(sections: Sequence[Section], *, order: str = '<', elf_class: int = 2, extended: bool = False) -> bytes:
    """An ELF64 file: header, each section's bytes, .shstrtab, then the section table (null first)."""
    names = bytearray(b'\0')
    name_offsets: list[int] = []
    for section in [*sections, Section('.shstrtab', SHT_STRTAB)]:
        name_offsets.append(len(names))
        names += section.name.encode() + b'\0'
    body = bytearray()
    offsets: list[int] = []
    header_size = struct.calcsize(_HEADER)
    for section in sections:
        body += b'\0' * (-(header_size + len(body)) % max(section.align, 1))
        offsets.append(header_size + len(body))
        body += section.data
    names_offset = header_size + len(body)
    body += names
    body += b'\0' * (-(header_size + len(body)) % 8)
    table_offset = header_size + len(body)
    count = len(sections) + 2
    strtab_index = count - 1
    null = struct.pack(f'{order}{_SECTION}', 0, 0, 0, 0, 0, count if extended else 0,
                       strtab_index if extended else 0, 0, 0, 0)
    table = bytearray(null)
    for section, name, offset in zip(sections, name_offsets, offsets, strict=False):
        size = section.nobits_size if section.kind == SHT_NOBITS else len(section.data)
        table += struct.pack(f'{order}{_SECTION}', name, section.kind, section.flags, section.address, offset, size, 0,
                             0, section.align, 0)
    table += struct.pack(f'{order}{_SECTION}', name_offsets[-1], SHT_STRTAB, 0, 0, names_offset, len(names), 0, 0, 1,
                         0)
    ident = b'\x7fELF' + bytes([elf_class, 1 if order == '<' else 2, 1]) + b'\0' * 9
    header = struct.pack(
        f'{order}{_HEADER}', ident, 3, 62, 1, 0x1000, 0, table_offset, 0, header_size, 0, 0,
        struct.calcsize(_SECTION), 0 if extended else count, _SHN_XINDEX if extended else strtab_index,
    )
    return header + bytes(body) + bytes(table)


def _identity(tmp_path: Path, name: str, data: bytes) -> ci.ContentIdentity:
    path = tmp_path / name
    path.write_bytes(data)
    return ci.content_identity(path)


class TestWhatTheIdentityLeavesOut:
    def test_two_builds_differing_only_in_their_build_id_are_one_program(self, tmp_path: Path) -> None:
        first = _identity(tmp_path, 'a', _image(_program(build_id=b'\x01' * 20)))
        second = _identity(tmp_path, 'b', _image(_program(build_id=b'\x02' * 20)))

        assert first == second
        assert ci.differing_sections(first, second) == ()

    @pytest.mark.parametrize('changed', [
        lambda: _program(debug_info=b'session suffix b'),
        lambda: _program(gdb_scripts=b'\x01another_printer.py\0'),
        lambda: _program(comment=b'rustc version 9.9.9\0'),
    ], ids=['debug_info', 'allocated_debug_gdb_scripts', 'comment'])
    def test_debug_sections_and_sections_that_are_not_loaded_do_not_count(
        self, tmp_path: Path, changed: Callable[[], list[Section]],
    ) -> None:
        first = _identity(tmp_path, 'a', _image(_program()))
        second = _identity(tmp_path, 'b', _image(changed()))

        assert first == second


class TestWhatTheIdentityKeeps:
    @pytest.mark.parametrize(('changed', 'section'), [
        (lambda: _program(text=b'\x90' * 31 + b'\xc3'), '.text'),
        (lambda: _program(bss_size=0x80), '.bss'),
        (lambda: _program(text_address=0x1100), '.text'),
        (lambda: _program(property_note=b'\x01' + b'\0' * 7), '.note.gnu.property'),
    ], ids=['code_byte', 'bss_size', 'text_address', 'another_note'])
    def test_a_change_to_a_loaded_section_is_a_new_identity_naming_that_section(
        self, tmp_path: Path, changed: Callable[[], list[Section]], section: str,
    ) -> None:
        first = _identity(tmp_path, 'a', _image(_program()))
        second = _identity(tmp_path, 'b', _image(changed()))

        assert first.digest != second.digest
        assert ci.differing_sections(first, second) == (section,)

    def test_the_identity_names_each_loaded_section_in_section_table_order(self, tmp_path: Path) -> None:
        identity = _identity(tmp_path, 'a', _image(_program()))

        assert [section.name for section in identity.sections] == [
            '.interp', '.note.gnu.property', '.note.gnu.build-id', '.text', '.bss',
        ]

    @pytest.mark.parametrize(('abi_tag', 'build_id', 'differing'), [
        (b'\0' * 16, b'\x02' * 20, ()),
        (b'\0' * 12 + b'\x01\0\0\0', b'\x01' * 20, ('.note',)),
    ], ids=['build_id_only', 'abi_tag'])
    def test_one_note_section_holding_a_build_id_and_another_note_counts_only_the_other(
        self, tmp_path: Path, abi_tag: bytes, build_id: bytes, differing: tuple[str, ...],
    ) -> None:
        def program(abi_tag: bytes, build_id: bytes) -> list[Section]:
            notes = _note(b'GNU\0', NT_GNU_ABI_TAG, abi_tag) + _note(b'GNU\0', NT_GNU_BUILD_ID, build_id)
            return [Section('.note', SHT_NOTE, SHF_ALLOC, 0x300, notes, align=4),
                    Section('.text', flags=SHF_ALLOC | SHF_EXECINSTR, address=0x1000, data=b'\x90' * 32, align=16)]

        first = _identity(tmp_path, 'a', _image(program(b'\0' * 16, b'\x01' * 20)))
        second = _identity(tmp_path, 'b', _image(program(abi_tag, build_id)))

        assert (first.digest == second.digest) is (differing == ())
        assert ci.differing_sections(first, second) == differing

    def test_a_section_only_one_build_has_is_named(self, tmp_path: Path) -> None:
        sections = _program()
        extra = Section('.rodata', flags=SHF_ALLOC, address=0x2800, data=b'panic message')
        first = _identity(tmp_path, 'a', _image(sections))
        second = _identity(tmp_path, 'b', _image([*sections, extra]))

        assert ci.differing_sections(first, second) == ('.rodata',)


class TestLayouts:
    def test_a_big_endian_image_reads_and_drops_its_build_id(self, tmp_path: Path) -> None:
        first = _identity(tmp_path, 'a', _image(_program(order='>', build_id=b'\x01' * 20), order='>'))
        second = _identity(tmp_path, 'b', _image(_program(order='>', build_id=b'\x02' * 20), order='>'))

        assert first == second
        assert first != _identity(tmp_path, 'c', _image(_program()))

    def test_extended_section_numbering_reads_as_the_plain_table_does(self, tmp_path: Path) -> None:
        plain = _identity(tmp_path, 'a', _image(_program()))
        extended = _identity(tmp_path, 'b', _image(_program(), extended=True))

        assert plain == extended


class TestRefusals:
    def test_a_file_that_is_not_elf_is_not_read_as_one(self, tmp_path: Path) -> None:
        path = tmp_path / 'libcore.rlib'
        path.write_bytes(b'!<arch>\nnot a program')

        assert ci.is_elf(path) is False
        assert ci.is_elf(tmp_path / 'absent') is False
        with pytest.raises(ci.ElfError, match='libcore.rlib.*magic'):
            ci.content_identity(path)

    def test_an_elf_file_is_elf(self, tmp_path: Path) -> None:
        path = tmp_path / 'program'
        path.write_bytes(_image(_program()))

        assert ci.is_elf(path) is True

    def test_a_32_bit_file_is_refused_naming_its_class(self, tmp_path: Path) -> None:
        path = tmp_path / 'program32'
        path.write_bytes(_image(_program(), elf_class=1))

        with pytest.raises(ci.ElfError, match='EI_CLASS 1'):
            ci.content_identity(path)

    def test_a_section_that_runs_past_the_end_of_the_file_is_refused_naming_it(self, tmp_path: Path) -> None:
        data = bytearray(_image(_program()))
        table_offset = struct.unpack_from('<Q', data, 0x28)[0]
        text_entry = table_offset + 4 * struct.calcsize(_SECTION)
        struct.pack_into('<Q', data, text_entry + 0x20, len(data) * 2)
        path = tmp_path / 'program'
        path.write_bytes(bytes(data))

        with pytest.raises(ci.ElfError, match=r'\.text.*past the end'):
            ci.content_identity(path)

    def test_a_section_table_past_the_end_of_the_file_is_refused_naming_it(self, tmp_path: Path) -> None:
        data = _image(_program())
        path = tmp_path / 'program'
        path.write_bytes(data[: len(data) - 10])

        with pytest.raises(ci.ElfError, match='section table'):
            ci.content_identity(path)

    def test_an_empty_file_is_refused(self, tmp_path: Path) -> None:
        path = tmp_path / 'empty'
        path.write_bytes(b'')

        with pytest.raises(ci.ElfError, match='empty'):
            ci.content_identity(path)

    def test_a_malformed_note_is_refused_naming_its_section(self, tmp_path: Path) -> None:
        sections = [replace(section, data=b'\xff' * 12) if section.name == '.note.gnu.build-id' else section
                    for section in _program()]
        path = tmp_path / 'program'
        path.write_bytes(_image(sections))

        with pytest.raises(ci.ElfError, match=r'\.note\.gnu\.build-id'):
            ci.content_identity(path)

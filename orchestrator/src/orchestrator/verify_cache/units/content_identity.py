"""The content identity of a test program (plans/verify-result-cache-prd-a8-recorded-runs.md A8.4): the
sha256 of its loaded sections without the build id and without debug sections, read from its ELF file
by a small struct parser.

What counts: the header's class, byte order, type, machine, entry and flags, then each allocated
section that is not a debug section, in section-table order, by its name, type, flags, address, size, entry
size, alignment and bytes. A section the file holds no bytes for (SHT_NOBITS) counts by those fields
alone. An allocated note section counts note by note, without the GNU build-id note. Debug sections are
the ones named ``.debug*`` or ``.zdebug*``, allocated or not: rustc writes a per-session suffix into
them, and allocates ``.debug_gdb_scripts``. Only 64-bit files are read, in either byte order.
"""
from __future__ import annotations

import hashlib
import mmap
import os
import struct
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Final

_MAGIC: Final = b'\x7fELF'
_ELFCLASS64: Final = 2
_BYTE_ORDERS: Final = {1: '<', 2: '>'}
_HEADER: Final = '16sHHIQQQIHHHHHH'
_SECTION: Final = 'IIQQQQIIQQ'
_NOTE_HEADER: Final = 'III'
_SHT_NOTE: Final = 7
_SHT_NOBITS: Final = 8
_SHF_ALLOC: Final = 0x2
_SHN_XINDEX: Final = 0xFFFF
_NT_GNU_BUILD_ID: Final = 3
_GNU_OWNER: Final = b'GNU\0'
_DEBUG_PREFIXES: Final = ('.debug', '.zdebug')


class ElfError(ValueError):
    """A file this reader will not take for an ELF64 program; the message names the file and the field."""


@dataclass(frozen=True)
class SectionDigest:
    """One counted section: its name and the sha256 of everything about it that counts."""

    name: str
    digest: str


@dataclass(frozen=True)
class ContentIdentity:
    """A program's identity, and the counted sections it is made of, in section-table order."""

    digest: str
    sections: tuple[SectionDigest, ...]


@dataclass(frozen=True)
class _Header:
    order: str
    fields: bytes
    table_offset: int
    entry_size: int
    count: int
    names_index: int


@dataclass(frozen=True)
class _Entry:
    index: int
    name_offset: int
    kind: int
    flags: int
    address: int
    offset: int
    size: int
    link: int
    alignment: int
    entry_size: int


def is_elf(path: Path) -> bool:
    """Whether *path* is a file that starts as an ELF file does."""
    try:
        with path.open('rb') as handle:
            return handle.read(len(_MAGIC)) == _MAGIC
    except OSError:
        return False


def content_identity(path: Path) -> ContentIdentity:
    """The identity of the program at *path*; ElfError when it is not an ELF64 file this reader can read."""
    with path.open('rb') as handle:
        if os.fstat(handle.fileno()).st_size == 0:
            raise ElfError(f'{path}: the file is empty')
        with mmap.mmap(handle.fileno(), 0, access=mmap.ACCESS_READ) as mapped, memoryview(mapped) as image:
            return _identity(image, str(path))


def differing_sections(first: ContentIdentity, second: ContentIdentity) -> tuple[str, ...]:
    """The names of the counted sections that differ between two identities, or that only one has."""
    ours, theirs = _by_name(first), _by_name(second)
    return tuple(name for name in dict.fromkeys([*ours, *theirs]) if ours.get(name) != theirs.get(name))


def _by_name(identity: ContentIdentity) -> dict[str, tuple[str, ...]]:
    named: dict[str, tuple[str, ...]] = {}
    for section in identity.sections:
        named[section.name] = (*named.get(section.name, ()), section.digest)
    return named


def _identity(image: memoryview, where: str) -> ContentIdentity:
    header = _header(image, where)
    entries, names_index = _section_table(image, header, where)
    with _section_bytes(image, entries[names_index], 'the section-name table', where) as table:
        names = bytes(table)
    sections = tuple(
        SectionDigest(name, _section_digest(image, entry, name, header.order, where))
        for entry in entries[1:]
        if entry.flags & _SHF_ALLOC and not (name := _name(names, entry, where)).startswith(_DEBUG_PREFIXES)
    )
    whole = hashlib.sha256(header.fields)
    for section in sections:
        whole.update(f'{section.name}\0{section.digest}\0'.encode())
    return ContentIdentity(whole.hexdigest(), sections)


def _header(image: memoryview, where: str) -> _Header:
    if bytes(image[: len(_MAGIC)]) != _MAGIC:
        raise ElfError(f'{where}: no ELF magic at the start of the file')
    if len(image) < struct.calcsize(_HEADER):
        raise ElfError(f'{where}: the file ({len(image)} bytes) is shorter than an ELF64 header')
    elf_class, byte_order = image[4], image[5]
    if elf_class != _ELFCLASS64:
        raise ElfError(f'{where}: EI_CLASS {elf_class}; only ELFCLASS64 ({_ELFCLASS64}) is read')
    order = _BYTE_ORDERS.get(byte_order)
    if order is None:
        raise ElfError(f'{where}: EI_DATA {byte_order} names no byte order')
    (_, elf_type, machine, _, entry, _, table_offset, flags, _, _, _, entry_size, count,
     names_index) = struct.unpack_from(order + _HEADER, image, 0)
    if table_offset == 0:
        raise ElfError(f'{where}: e_shoff is 0, so the file has no section table')
    if entry_size != struct.calcsize(_SECTION):
        raise ElfError(f'{where}: e_shentsize {entry_size}, not the {struct.calcsize(_SECTION)} of an ELF64 section')
    fields = struct.pack('>2sHHQI', bytes([elf_class, byte_order]), elf_type, machine, entry, flags)
    return _Header(order, fields, table_offset, entry_size, count, names_index)


def _section_table(image: memoryview, header: _Header, where: str) -> tuple[tuple[_Entry, ...], int]:
    """Every section header, the null one first, and the index of the section-name table; e_shnum 0
    and e_shstrndx SHN_XINDEX are read from the null entry, as extended numbering stores them."""
    first = _entry(image, header, 0, where)
    count = header.count or first.size
    names_index = first.link if header.names_index == _SHN_XINDEX else header.names_index
    if header.table_offset + count * header.entry_size > len(image):
        raise ElfError(f'{where}: the section table (e_shoff {header.table_offset}, {count} entries) runs past the '
                       f'end of the file ({len(image)} bytes)')
    if not 0 < names_index < count:
        raise ElfError(f'{where}: e_shstrndx {names_index} names none of the {count} sections')
    return tuple(_entry(image, header, index, where) for index in range(count)), names_index


def _entry(image: memoryview, header: _Header, index: int, where: str) -> _Entry:
    offset = header.table_offset + index * header.entry_size
    if offset + header.entry_size > len(image):
        raise ElfError(f'{where}: the section table (e_shoff {header.table_offset}) runs past the end of the file '
                       f'({len(image)} bytes)')
    (name_offset, kind, flags, address, data_offset, size, link, _, alignment,
     entry_size) = struct.unpack_from(header.order + _SECTION, image, offset)
    return _Entry(index, name_offset, kind, flags, address, data_offset, size, link, alignment, entry_size)


def _name(names: bytes, entry: _Entry, where: str) -> str:
    end = names.find(b'\0', entry.name_offset)
    if entry.name_offset >= len(names) or end < 0:
        raise ElfError(f'{where}: section {entry.index} has name offset {entry.name_offset}, outside the '
                       f'section-name table ({len(names)} bytes)')
    return names[entry.name_offset:end].decode('utf-8', 'backslashreplace')


def _section_bytes(image: memoryview, entry: _Entry, name: str, where: str) -> memoryview:
    if entry.offset + entry.size > len(image):
        raise ElfError(f'{where}: section {name} (offset {entry.offset}, size {entry.size}) runs past the end of '
                       f'the file ({len(image)} bytes)')
    return image[entry.offset:entry.offset + entry.size]


def _section_digest(image: memoryview, entry: _Entry, name: str, order: str, where: str) -> str:
    digest = hashlib.sha256(name.encode() + b'\0')
    digest.update(struct.pack('>IQQQQQ', entry.kind, entry.flags, entry.address, entry.size, entry.entry_size,
                              entry.alignment))
    if entry.kind == _SHT_NOBITS:
        return digest.hexdigest()
    with _section_bytes(image, entry, name, where) as data:
        if entry.kind != _SHT_NOTE:
            digest.update(data)
            return digest.hexdigest()
        for owner, kind, note in _notes(data, order, 8 if entry.alignment == 8 else 4, name, where):
            if (owner, kind) != (_GNU_OWNER, _NT_GNU_BUILD_ID):
                digest.update(note)
    return digest.hexdigest()


def _notes(data: memoryview, order: str, alignment: int, name: str, where: str) -> Iterator[tuple[bytes, int, bytes]]:
    """Each note of a note section: its owner, its type and its whole bytes, padding included. The
    descriptor starts at the header and owner rounded up to *alignment*, and the next note at the
    descriptor's end rounded up the same way, both counted from the note's start."""
    header_size = struct.calcsize(_NOTE_HEADER)
    position = 0
    while position < len(data):
        if position + header_size > len(data):
            raise ElfError(f'{where}: note section {name} ends inside a note header at byte {position}')
        owner_size, descriptor_size, kind = struct.unpack_from(order + _NOTE_HEADER, data, position)
        descriptor_start = _aligned(header_size + owner_size, alignment)
        descriptor_end = position + descriptor_start + descriptor_size
        if descriptor_end > len(data):
            raise ElfError(f'{where}: note section {name} has a note at byte {position} (owner {owner_size} bytes, '
                           f'descriptor {descriptor_size}) running past its end ({len(data)} bytes)')
        end = min(position + _aligned(descriptor_start + descriptor_size, alignment), len(data))
        owner_start = position + header_size
        yield bytes(data[owner_start:owner_start + owner_size]), kind, bytes(data[position:end])
        position = end


def _aligned(size: int, alignment: int) -> int:
    return size + -size % alignment

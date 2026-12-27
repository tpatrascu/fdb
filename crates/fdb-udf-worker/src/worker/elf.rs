//! Strict ELF64 subset. Inspect only the immutable file, even while
//! relocating. Never chase pointers in the writable image. Accept only
//! shared objects with a section table agreeing with PT_DYNAMIC. No
//! dependency resolution, interpreters, constructors, PLT, IFUNC or TLS.

use fdb_udf_worker::wire::{DENIED, INVALID, MAX_EXPORT, MISSING};
use libc::{
    self as c, Elf64_Ehdr as Header, Elf64_Phdr as Program, Elf64_Shdr as Section,
    Elf64_Sym as Symbol,
};
use std::ptr;

const PAGE: usize = 4096;
const LOAD: u32 = 1;
const DYNAMIC: u32 = 2;
const RELRO: u32 = 0x6474e552;
const R: u32 = 4;
const W: u32 = 2;
const X: u32 = 1;
type Result<T> = std::result::Result<T, u32>;

pub(super) struct Image {
    pub function: fdb_udf::Function,
    pub init: Option<fdb_udf::Init>,
    pub scratch: *mut u8,
    pub length: usize,
}

fn require(condition: bool) -> Result<()> {
    if condition { Ok(()) } else { Err(INVALID) }
}

fn range(file: &[u8], at: u64, len: u64) -> Result<&[u8]> {
    file.get(at as usize..at.checked_add(len).ok_or(INVALID)? as usize)
        .ok_or(INVALID)
}

// Only these fixed integer records have all bit patterns valid. The binary
// is built exclusively on little-endian 64-bit x86.
macro_rules! record {
    ($name:ident,$ty:ty) => {
        fn $name(bytes: &[u8], i: usize) -> Result<$ty> {
            let width = size_of::<$ty>();
            let offset = i.checked_mul(width).ok_or(INVALID)?;
            let record = range(bytes, offset as u64, width as u64)?;
            // SAFETY: immutable sealed file, exact checked record length.
            // These C structures contain only integers. No alignment assumed.
            Ok(unsafe { record.as_ptr().cast::<$ty>().read_unaligned() })
        }
    };
}
record!(header, Header);
record!(program, Program);
record!(section, Section);
record!(symbol, Symbol);
record!(dynamic, [u64; 2]);
record!(rela, [u64; 3]);

fn covers(base: u64, len: u64, at: u64, size: u64) -> bool {
    at >= base && size <= len && at - base <= len - size
}

struct Object<'a> {
    file: &'a [u8],
    sections: &'a [u8],
    loads: [Option<Program>; 16],
    count: usize,
    span: usize,
    dynamic: Program,
    relro: Option<Program>,
}

impl<'a> Object<'a> {
    fn parse(file: &'a [u8], memory: usize) -> Result<Self> {
        let h = header(file, 0)?;
        require(
            &h.e_ident[..7] == b"\x7fELF\x02\x01\x01"
                && matches!(h.e_ident[7], 0 | 3)
                && h.e_type == 3
                && h.e_machine == 62
                && h.e_version == 1
                && h.e_flags == 0
                && h.e_entry == 0
                && h.e_ehsize as usize == size_of::<Header>()
                && h.e_phentsize as usize == size_of::<Program>()
                && (1..=64).contains(&h.e_phnum)
                && h.e_shentsize as usize == size_of::<Section>()
                && (1..=4096).contains(&h.e_shnum)
                && h.e_shstrndx < h.e_shnum,
        )?;
        let programs = range(file, h.e_phoff, h.e_phnum as u64 * h.e_phentsize as u64)?;
        let sections = range(file, h.e_shoff, h.e_shnum as u64 * h.e_shentsize as u64)?;
        let mut loads = [None; 16];
        let mut count = 0;
        let mut span = 0;
        let mut dyn_seg = None;
        let mut relro = None;
        for i in 0..h.e_phnum as usize {
            let p = program(programs, i)?;
            range(file, p.p_offset, p.p_filesz)?;
            let end = p.p_vaddr.checked_add(p.p_memsz).ok_or(INVALID)?;
            require(
                p.p_filesz <= p.p_memsz
                    && end <= memory as u64
                    && p.p_flags & !7 == 0
                    && p.p_flags & (W | X) != W | X
                    && (p.p_align == 0 || p.p_align.is_power_of_two()),
            )?;
            match p.p_type {
                LOAD => {
                    let page = p.p_vaddr as usize / PAGE * PAGE;
                    require(
                        p.p_flags & R != 0
                            && p.p_memsz > 0
                            && p.p_align <= PAGE as u64
                            && p.p_vaddr % PAGE as u64 == p.p_offset % PAGE as u64
                            && count < loads.len()
                            && page >= span,
                    )?;
                    span = (end as usize).next_multiple_of(PAGE);
                    loads[count] = Some(p);
                    count += 1;
                }
                DYNAMIC if dyn_seg.is_none() => dyn_seg = Some(p),
                RELRO if relro.is_none() => relro = Some(p),
                // PT_NULL, NOTE, PHDR, GNU_EH_FRAME, GNU_PROPERTY.
                0 | 4 | 6 | 0x6474e550 | 0x6474e553 => (),
                0x6474e551 if p.p_flags & X == 0 => (), // GNU_STACK
                _ => return Err(INVALID),
            }
        }
        require(count > 0 && span <= memory)?;
        let obj = Self {
            file,
            sections,
            loads,
            count,
            span,
            dynamic: dyn_seg.ok_or(INVALID)?,
            relro,
        };
        if let Some(p) = relro {
            require(obj.contains(p.p_vaddr, p.p_memsz, W))?;
        }
        Ok(obj)
    }

    fn segments(&self) -> impl Iterator<Item = &Program> {
        self.loads[..self.count].iter().flatten()
    }

    fn contains(&self, at: u64, size: u64, flags: u32) -> bool {
        self.segments()
            .any(|p| p.p_flags & flags == flags && covers(p.p_vaddr, p.p_memsz, at, size))
    }

    fn bytes(&self, s: &Section) -> Result<&'a [u8]> {
        range(self.file, s.sh_offset, s.sh_size)
    }

    fn tables(&self) -> Result<(Section, Section, Option<Section>)> {
        let mut symbols = None;
        let mut relocs = None;
        let mut dyn_section = None;
        for i in 0..self.sections.len() / size_of::<Section>() {
            let s = section(self.sections, i)?;
            let flags = s.sh_flags;
            require(
                flags & 0x400 == 0
                    && flags & 5 != 5
                    && (s.sh_addralign == 0 || s.sh_addralign.is_power_of_two()),
            )?;
            if s.sh_type != 8 {
                self.bytes(&s)?;
            }
            if flags & 2 != 0 && s.sh_size > 0 {
                require(self.segments().any(|p| {
                    (flags & 1 == 0 || p.p_flags & W != 0)
                        && (flags & 4 == 0 || p.p_flags & X != 0)
                        && covers(p.p_vaddr, p.p_memsz, s.sh_addr, s.sh_size)
                        && (s.sh_type == 8
                            || (covers(p.p_offset, p.p_filesz, s.sh_offset, s.sh_size)
                                && s.sh_addr - p.p_vaddr == s.sh_offset - p.p_offset))
                }))?;
            }
            match s.sh_type {
                11 if symbols.is_none() => symbols = Some((i, s)),
                4 if relocs.is_none() => relocs = Some(s),
                6 if dyn_section.is_none() => dyn_section = Some(s),
                // NULL, PROGBITS, SYMTAB, STRTAB, HASH, NOTE, NOBITS, GNU_HASH.
                0 | 1 | 2 | 3 | 5 | 7 | 8 | 0x6ffffff6 => (),
                _ => return Err(INVALID),
            }
        }
        let (index, syms) = symbols.ok_or(INVALID)?;
        let names = section(self.sections, syms.sh_link as usize)?;
        let d = dyn_section.ok_or(INVALID)?;
        require(
            syms.sh_flags == 2
                && syms.sh_entsize == 24
                && syms.sh_size.is_multiple_of(24)
                && syms.sh_size >= 48
                && names.sh_type == 3
                && names.sh_flags == 2
                && d.sh_link == syms.sh_link
                && d.sh_entsize == 16
                && d.sh_size.is_multiple_of(16)
                && d.sh_flags & 2 != 0
                && d.sh_offset == self.dynamic.p_offset
                && d.sh_addr == self.dynamic.p_vaddr
                && d.sh_size == self.dynamic.p_filesz,
        )?;
        if let Some(s) = relocs {
            require(
                s.sh_flags == 2
                    && s.sh_entsize == 24
                    && s.sh_size.is_multiple_of(24)
                    && s.sh_link as usize == index,
            )?;
        }
        let mut required = 0u32;
        let mut done = false;
        for bytes in self.bytes(&d)?.as_chunks::<16>().0 {
            let [tag, val] = dynamic(bytes, 0)?;
            require(!done || tag == 0)?;
            let mask = match tag {
                0 => {
                    done = true;
                    0
                }
                5 if val == names.sh_addr => 1,
                6 if val == syms.sh_addr => 2,
                10 if val == names.sh_size => 4,
                11 if val == 24 => 8,
                7 if relocs.is_some_and(|s| val == s.sh_addr) => 16,
                8 if relocs.is_some_and(|s| val == s.sh_size) => 32,
                9 if relocs.is_some() && val == 24 => 64,
                0x6ffffff9 if relocs.is_some_and(|s| val <= s.sh_size / 24) => 0,
                4 | 0x6ffffef5 if self.contains(val, 8, R) => 0, // unused hash tables
                16 | 24 if val == 0 => 0,                        // SYMBOLIC, BIND_NOW
                30 if val & !10 == 0 => 0,
                0x6ffffffb if val & !1 == 0 => 0,
                _ => return Err(INVALID),
            };
            require(required & mask == 0)?;
            required |= mask;
        }
        require(done && required == if relocs.is_some() { 127 } else { 15 })?;
        Ok((syms, names, relocs))
    }

    fn exports(
        &self,
        syms: Section,
        names: Section,
        name: &[u8],
    ) -> Result<(usize, Option<usize>)> {
        let names = self.bytes(&names)?;
        let symbols = self.bytes(&syms)?;
        require(symbols[..24] == [0; 24] && names.first() == Some(&0))?;
        let mut entry = None;
        let mut init = None;
        for bytes in symbols[24..].as_chunks::<24>().0 {
            let s = symbol(bytes, 0)?;
            let dest = section(self.sections, s.st_shndx as usize)?;
            require(
                s.st_info == 0x12
                    && s.st_other == 0
                    && s.st_shndx != 0
                    && dest.sh_type == 1
                    && dest.sh_flags & 6 == 6
                    && covers(dest.sh_addr, dest.sh_size, s.st_value, s.st_size.max(1))
                    && self.contains(s.st_value, s.st_size.max(1), X),
            )?;
            let rest = names.get(s.st_name as usize..).ok_or(INVALID)?;
            let len = rest
                .iter()
                .take(MAX_EXPORT + 1)
                .position(|&b| b == 0)
                .ok_or(INVALID)?;
            require(len != 0)?;
            let exported = &rest[..len];
            if exported == name {
                require(entry.replace(s.st_value as usize).is_none())?;
            }
            if exported == b"fdb_udf_init" {
                require(init.replace(s.st_value as usize).is_none())?;
            }
        }
        Ok((entry.ok_or(MISSING)?, init))
    }
}

pub(super) fn load(file: &[u8], name: &[u8], memory: usize) -> Result<Image> {
    let obj = Object::parse(file, memory)?;
    let (symbols, names, relocations) = obj.tables()?;
    let (entry, init) = obj.exports(symbols, names, name)?;
    // SAFETY: allocate one anonymous, initially non-executable region. Its
    // lifetime is the worker's. All error paths park until the host reaps it.
    let base = unsafe {
        c::mmap(
            ptr::null_mut(),
            memory,
            c::PROT_READ | c::PROT_WRITE,
            c::MAP_PRIVATE | c::MAP_ANONYMOUS,
            -1,
            0,
        )
    };
    if base == c::MAP_FAILED || base.is_null() {
        return Err(DENIED);
    }
    let base = base.cast::<u8>();
    for p in obj.segments() {
        let src = range(file, p.p_offset, p.p_filesz)?;
        // SAFETY: disjoint checked segment within memory. Anonymous BSS
        // remains zero. Source is a separate, sealed read-only mapping.
        unsafe {
            ptr::copy_nonoverlapping(src.as_ptr(), base.add(p.p_vaddr as usize), src.len());
        }
    }
    if let Some(s) = relocations {
        for bytes in obj.bytes(&s)?.as_chunks::<24>().0 {
            let [at, info, addend] = rela(bytes, 0)?;
            require(info == 8 && obj.contains(at, 8, W) && obj.contains(addend, 1, R))?;
            // SAFETY: only R_X86_64_RELATIVE with symbol zero. Both the
            // eight-byte write and its target lie in checked segments.
            unsafe {
                base.add(at as usize)
                    .cast::<*mut u8>()
                    .write_unaligned(base.add(addend as usize));
            }
        }
    }
    // SAFETY: all page ranges are aligned, non-overlapping and inside the
    // anonymous mapping. Leave holes inaccessible. No segment is ever W+X.
    unsafe {
        if c::mprotect(base.cast(), obj.span, c::PROT_NONE) != 0 {
            return Err(DENIED);
        }
        for p in obj.segments() {
            let page = p.p_vaddr as usize / PAGE * PAGE;
            let len = (p.p_vaddr + p.p_memsz) as usize - page;
            let prot = match p.p_flags {
                4 => c::PROT_READ,
                5 => c::PROT_READ | c::PROT_EXEC,
                6 => c::PROT_READ | c::PROT_WRITE,
                _ => return Err(INVALID),
            };
            if c::mprotect(base.add(page).cast(), len, prot) != 0 {
                return Err(DENIED);
            }
        }
        if let Some(p) = obj.relro {
            let page = p.p_vaddr as usize / PAGE * PAGE;
            let end = (p.p_vaddr + p.p_memsz) as usize / PAGE * PAGE;
            if end > page && c::mprotect(base.add(page).cast(), end - page, c::PROT_READ) != 0 {
                return Err(DENIED);
            }
        }
        // Only defined executable symbols validated above become function
        // pointers. The caller must install the final filter before use.
        Ok(Image {
            function: std::mem::transmute::<*mut u8, fdb_udf::Function>(base.add(entry)),
            init: init.map(|at| std::mem::transmute::<*mut u8, fdb_udf::Init>(base.add(at))),
            scratch: base.add(obj.span),
            length: memory - obj.span,
        })
    }
}

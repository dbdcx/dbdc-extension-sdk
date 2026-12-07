//! The Canonical ABI on the shared heap: how the types of the interfaces (spec/*.wit) lie in memory.
//!
//! An extension is a core module that exports the functions of its interfaces. Arguments are core values. A result that
//! is more than one core value is in memory, at the address that the function returns. Layouts follow from the types,
//! as the Canonical ABI says: fields at their alignment, variants as a byte with the case and then the payload.

use crate::{Error, Heap, Result};

/// A type of an interface in memory.
pub trait Layout: Sized {
    const SIZE: u32;
    const ALIGN: u32;
    /// Whether a value owns memory besides its own, so that the extension must free it (`cabi_post_…`).
    const OWNS: bool = false;
}

/// A type that the host reads.
pub trait Lift: Layout {
    fn lift(heap: &dyn Heap, address: u32) -> Result<Self>;
}

/// A type that the host writes: the results of its own functions.
pub trait Lower: Layout {
    fn lower(&self, heap: &dyn Heap, address: u32) -> Result<()>;
}

pub const fn align_to(offset: u32, align: u32) -> u32 {
    offset.div_ceil(align) * align
}

pub const fn max(a: u32, b: u32) -> u32 {
    if a > b { a } else { b }
}

macro_rules! numbers {
    ($($number:ty),*) => {$(
        impl Layout for $number {
            const SIZE: u32 = size_of::<$number>() as u32;
            const ALIGN: u32 = size_of::<$number>() as u32;
        }

        impl Lift for $number {
            fn lift(heap: &dyn Heap, address: u32) -> Result<Self> {
                let bytes = heap.read(address, Self::SIZE)?;
                Ok(<$number>::from_le_bytes(bytes.try_into().map_err(|_| Error::new("short read"))?))
            }
        }

        impl Lower for $number {
            fn lower(&self, heap: &dyn Heap, address: u32) -> Result<()> {
                heap.write(address, &self.to_le_bytes())
            }
        }
    )*};
}
numbers!(u8, u16, u32, u64);

impl Layout for bool {
    const SIZE: u32 = 1;
    const ALIGN: u32 = 1;
}

impl Lift for bool {
    fn lift(heap: &dyn Heap, address: u32) -> Result<Self> {
        Ok(u8::lift(heap, address)? != 0)
    }
}

impl Lower for bool {
    fn lower(&self, heap: &dyn Heap, address: u32) -> Result<()> {
        u8::from(*self).lower(heap, address)
    }
}

impl<T: Layout> Layout for Option<T> {
    const SIZE: u32 = align_to(align_to(1, T::ALIGN) + T::SIZE, T::ALIGN);
    const ALIGN: u32 = T::ALIGN;
    const OWNS: bool = T::OWNS;
}

impl<T: Lift> Lift for Option<T> {
    fn lift(heap: &dyn Heap, address: u32) -> Result<Self> {
        match u8::lift(heap, address)? {
            0 => Ok(None),
            1 => T::lift(heap, address + align_to(1, T::ALIGN)).map(Some),
            case => Err(Error::new(format!("invalid case {case} of an option"))),
        }
    }
}

impl<T: Lower> Lower for Option<T> {
    fn lower(&self, heap: &dyn Heap, address: u32) -> Result<()> {
        if let Some(value) = self {
            value.lower(heap, address + align_to(1, T::ALIGN))?;
        }
        u8::from(self.is_some()).lower(heap, address)
    }
}

impl<T: Layout, E: Layout> Layout for std::result::Result<T, E> {
    const SIZE: u32 = align_to(align_to(1, Self::ALIGN) + max(T::SIZE, E::SIZE), Self::ALIGN);
    const ALIGN: u32 = max(T::ALIGN, E::ALIGN);
    const OWNS: bool = T::OWNS || E::OWNS;
}

impl<T: Lower, E: Lower> Lower for std::result::Result<T, E> {
    fn lower(&self, heap: &dyn Heap, address: u32) -> Result<()> {
        let payload = address + align_to(1, Self::ALIGN);
        match self {
            Ok(value) => value.lower(heap, payload)?,
            Err(error) => error.lower(heap, payload)?,
        }
        u8::from(self.is_err()).lower(heap, address)
    }
}

impl<A: Layout, B: Layout> Layout for (A, B) {
    const SIZE: u32 = align_to(align_to(A::SIZE, B::ALIGN) + B::SIZE, Self::ALIGN);
    const ALIGN: u32 = max(A::ALIGN, B::ALIGN);
    const OWNS: bool = A::OWNS || B::OWNS;
}

impl<A: Lift, B: Lift> Lift for (A, B) {
    fn lift(heap: &dyn Heap, address: u32) -> Result<Self> {
        let second = address + align_to(A::SIZE, B::ALIGN);
        Ok((A::lift(heap, address)?, B::lift(heap, second)?))
    }
}

/// The elements of a list at an address.
pub fn lift_list<T: Lift>(heap: &dyn Heap, address: u32, length: u32) -> Result<Vec<T>> {
    let bytes = length.checked_mul(T::SIZE).and_then(|size| address.checked_add(size));
    bytes.ok_or_else(|| Error::new("a list exceeds the heap"))?;
    (0..length)
        .map(|index| T::lift(heap, address + index * T::SIZE))
        .collect()
}

pub fn lift_string(heap: &dyn Heap, address: u32, length: u32) -> Result<String> {
    String::from_utf8(heap.read(address, length)?).map_err(Error::other)
}

impl<T: Layout> Layout for Vec<T> {
    const SIZE: u32 = 8;
    const ALIGN: u32 = 4;
    const OWNS: bool = true;
}

impl<T: Lift> Lift for Vec<T> {
    fn lift(heap: &dyn Heap, address: u32) -> Result<Self> {
        lift_list(heap, u32::lift(heap, address)?, u32::lift(heap, address + 4)?)
    }
}

impl Layout for String {
    const SIZE: u32 = 8;
    const ALIGN: u32 = 4;
    const OWNS: bool = true;
}

impl Lift for String {
    fn lift(heap: &dyn Heap, address: u32) -> Result<Self> {
        lift_string(heap, u32::lift(heap, address)?, u32::lift(heap, address + 4)?)
    }
}

/// Declares a record of an interface: `record! { pub struct Name { pub field: Type, … } }`. With `write` before it, the
/// host can also write it.
#[macro_export]
#[doc(hidden)]
macro_rules! record {
    (write $(#[$meta:meta])* pub struct $name:ident { $($(#[$field_meta:meta])* pub $field:ident: $type:ty,)* }) => {
        $crate::record! { $(#[$meta])* pub struct $name { $($(#[$field_meta])* pub $field: $type,)* } }

        impl $crate::canonical::Lower for $name {
            fn lower(&self, heap: &dyn $crate::Heap, address: u32) -> $crate::Result<()> {
                let mut end = address;
                $(
                    end = $crate::canonical::align_to(end, <$type as $crate::canonical::Layout>::ALIGN);
                    $crate::canonical::Lower::lower(&self.$field, heap, end)?;
                    end += <$type as $crate::canonical::Layout>::SIZE;
                )*
                let _ = end;
                Ok(())
            }
        }
    };
    ($(#[$meta:meta])* pub struct $name:ident { $($(#[$field_meta:meta])* pub $field:ident: $type:ty,)* }) => {
        $(#[$meta])*
        pub struct $name { $($(#[$field_meta])* pub $field: $type,)* }

        impl $crate::canonical::Layout for $name {
            const SIZE: u32 = {
                let mut end = 0;
                $(end = $crate::canonical::align_to(end, <$type as $crate::canonical::Layout>::ALIGN)
                    + <$type as $crate::canonical::Layout>::SIZE;)*
                $crate::canonical::align_to(end, Self::ALIGN)
            };
            const ALIGN: u32 = {
                let mut align = 1;
                $(align = $crate::canonical::max(align, <$type as $crate::canonical::Layout>::ALIGN);)*
                align
            };
            const OWNS: bool = false $(|| <$type as $crate::canonical::Layout>::OWNS)*;
        }

        impl $crate::canonical::Lift for $name {
            fn lift(heap: &dyn $crate::Heap, address: u32) -> $crate::Result<Self> {
                let mut end = address;
                $(
                    end = $crate::canonical::align_to(end, <$type as $crate::canonical::Layout>::ALIGN);
                    let $field = <$type as $crate::canonical::Lift>::lift(heap, end)?;
                    end += <$type as $crate::canonical::Layout>::SIZE;
                )*
                let _ = end;
                Ok(Self { $($field,)* })
            }
        }
    };
}

/// Declares a variant or an enum of an interface: `variant! { pub enum Name { Case, Case(Type), … } }`. With `write`
/// before it, the host can also write it.
#[macro_export]
#[doc(hidden)]
macro_rules! variant {
    (write $(#[$meta:meta])* pub enum $name:ident { $($(#[$case_meta:meta])* $case:ident $(($type:ty))?,)* }) => {
        $crate::variant! { $(#[$meta])* pub enum $name { $($(#[$case_meta])* $case $(($type))?,)* } }

        impl $crate::canonical::Lower for $name {
            #[allow(unused_assignments, irrefutable_let_patterns)]
            fn lower(&self, heap: &dyn $crate::Heap, address: u32) -> $crate::Result<()> {
                let mut index = 0u8;
                $(
                    if matches!(self, $crate::variant!(@pattern Self::$case $(($type))?)) {
                        $(
                            if let Self::$case(payload) = self {
                                <$type as $crate::canonical::Lower>::lower(payload, heap, address + Self::PAYLOAD)?;
                            }
                        )?
                        return $crate::canonical::Lower::lower(&index, heap, address);
                    }
                    index += 1;
                )*
                Ok(())
            }
        }
    };
    (@pattern $enum:ident::$case:ident ($type:ty)) => { $enum::$case(_) };
    (@pattern $enum:ident::$case:ident) => { $enum::$case };
    ($(#[$meta:meta])* pub enum $name:ident { $($(#[$case_meta:meta])* $case:ident $(($type:ty))?,)* }) => {
        $(#[$meta])*
        pub enum $name { $($(#[$case_meta])* $case $(($type))?,)* }

        impl $name {
            const PAYLOAD: u32 = $crate::canonical::align_to(1, <Self as $crate::canonical::Layout>::ALIGN);
        }

        // Enums have no payloads
        #[allow(unused_mut)]
        impl $crate::canonical::Layout for $name {
            const SIZE: u32 = {
                let mut size = 0;
                $($(size = $crate::canonical::max(size, <$type as $crate::canonical::Layout>::SIZE);)?)*
                $crate::canonical::align_to(Self::PAYLOAD + size, Self::ALIGN)
            };
            const ALIGN: u32 = {
                let mut align = 1;
                $($(align = $crate::canonical::max(align, <$type as $crate::canonical::Layout>::ALIGN);)?)*
                align
            };
            const OWNS: bool = false $($(|| <$type as $crate::canonical::Layout>::OWNS)?)*;
        }

        impl $crate::canonical::Lift for $name {
            #[allow(unused_assignments)]
            fn lift(heap: &dyn $crate::Heap, address: u32) -> $crate::Result<Self> {
                let case = <u8 as $crate::canonical::Lift>::lift(heap, address)?;
                let mut index = 0;
                $(
                    if case == index {
                        return Ok(Self::$case $((
                            <$type as $crate::canonical::Lift>::lift(heap, address + Self::PAYLOAD)?
                        ))?);
                    }
                    index += 1;
                )*
                Err($crate::Error::new(format!("invalid case {case} of {}", stringify!($name))))
            }
        }
    };
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;

    struct Bytes(RefCell<Vec<u8>>);

    impl Heap for Bytes {
        fn read(&self, offset: u32, length: u32) -> Result<Vec<u8>> {
            let range = offset as usize..offset as usize + length as usize;
            let bytes = self.0.borrow();
            bytes
                .get(range)
                .map(<[u8]>::to_vec)
                .ok_or_else(|| Error::new("out of range"))
        }

        fn write(&self, offset: u32, bytes: &[u8]) -> Result<()> {
            self.0.borrow_mut()[offset as usize..][..bytes.len()].copy_from_slice(bytes);
            Ok(())
        }
    }

    record! {
        #[derive(Debug, PartialEq)]
        pub struct Sample {
            pub flag: bool,
            pub total: Option<u64>,
            pub name: String,
            pub pairs: Vec<(u32, u64)>,
        }
    }

    variant! {
        #[derive(Debug, PartialEq)]
        pub enum Choice {
            None,
            Number(u32),
            Sample(Sample),
        }
    }

    #[test]
    fn layouts_follow_the_canonical_abi() {
        assert_eq!((Option::<u64>::SIZE, Option::<u64>::ALIGN), (16, 8));
        assert_eq!((<(u32, u64)>::SIZE, <(u32, u64)>::ALIGN), (16, 8));
        // flag at 0, total at 8, name at 24, pairs at 32
        assert_eq!((Sample::SIZE, Sample::ALIGN), (40, 8));
        assert_eq!((Choice::SIZE, Choice::ALIGN), (48, 8));
        assert_eq!(
            (
                std::result::Result::<u32, u8>::SIZE,
                std::result::Result::<u32, u8>::ALIGN
            ),
            (8, 4)
        );
        assert!((Choice::OWNS, Option::<u64>::OWNS) == (true, false));
    }

    variant! { write
        #[derive(Debug, PartialEq)]
        pub enum Written {
            Nothing,
            Length(u32),
            Point(Point),
        }
    }

    record! { write
        #[derive(Debug, PartialEq)]
        pub struct Point {
            pub status: u16,
            pub length: Option<u32>,
        }
    }

    #[test]
    fn what_the_host_writes_reads_the_same() {
        let heap = Bytes(RefCell::new(vec![0xff; 64]));
        let point = Point {
            status: 404,
            length: Some(7),
        };
        for written in [Written::Nothing, Written::Length(3), Written::Point(point)] {
            written.lower(&heap, 8).unwrap();
            assert_eq!(Written::lift(&heap, 8).unwrap(), written);
        }
    }

    #[test]
    fn values_are_read_where_they_lie() {
        let heap = Bytes(RefCell::new(vec![0; 128]));
        heap.write(64, b"name").unwrap();
        for (address, value) in [(72, 1u64), (80, 2), (88, 3), (96, 4)] {
            value.lower(&heap, address).unwrap();
        }
        2u8.lower(&heap, 0).unwrap();
        1u8.lower(&heap, 8).unwrap();
        1u8.lower(&heap, 16).unwrap();
        7u64.lower(&heap, 24).unwrap();
        for (address, value) in [(32, 64u32), (36, 4), (40, 72), (44, 2)] {
            value.lower(&heap, address).unwrap();
        }
        let sample = Sample {
            flag: true,
            total: Some(7),
            name: "name".into(),
            pairs: vec![(1, 2), (3, 4)],
        };
        assert_eq!(Choice::lift(&heap, 0).unwrap(), Choice::Sample(sample));
        3u8.lower(&heap, 0).unwrap();
        assert!(Choice::lift(&heap, 0).is_err(), "there is no fourth case");
        assert!(lift_list::<u64>(&heap, 72, u32::MAX).is_err(), "longer than the heap");
    }
}

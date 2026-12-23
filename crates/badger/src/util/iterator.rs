//! [`KvIterator`]: the internal iterator interface shared by table, concat,
//! merge (and later memtable) iterators. Port of Go's `y.Iterator`.
//!
//! Keys are internal keys (user key + version). Go's `Close` is `Drop` here.

use super::keys::{compare_keys, parse_key};
use super::value::ValueStruct;
use crate::error::Error;

/// What stopped an iterator before the end of its data.
#[derive(Debug)]
pub struct Unreadable {
    pub error: Error,
    /// Where the unread part starts: every entry before this internal key
    /// was seen (after it, for reversed iterators). Empty if not known.
    pub from: Vec<u8>,
}

impl Unreadable {
    /// Whether the unread part starts only after the internal key `key`.
    pub(crate) fn is_past(&self, key: &[u8], reversed: bool) -> bool {
        if self.from.is_empty() {
            return false;
        }
        let ord = compare_keys(&self.from, key);
        if reversed { ord.is_lt() } else { ord.is_gt() }
    }

    /// Whether no user key with `prefix` (no version of the key `prefix`, if
    /// `exact`) can be in the unread part.
    pub(crate) fn is_past_prefix(&self, prefix: &[u8], exact: bool, reversed: bool) -> bool {
        if self.from.is_empty() {
            return false;
        }
        let from = parse_key(&self.from);
        if reversed {
            from < prefix
        } else {
            from > prefix && (exact || !from.starts_with(prefix))
        }
    }
}

pub trait KvIterator {
    /// Moves to the next entry (the previous one for reversed iterators).
    fn next(&mut self);
    /// Moves to the first entry (the last one for reversed iterators).
    fn rewind(&mut self);
    /// Moves to the first entry at or after `key` (at or before it, if reversed).
    fn seek(&mut self, key: &[u8]);
    /// The current internal key. Only meaningful while [`KvIterator::valid`].
    fn key(&self) -> &[u8];
    /// The current value. Only meaningful while [`KvIterator::valid`].
    fn value(&self) -> ValueStruct<'_>;
    fn valid(&self) -> bool;
    /// Why the iterator is not valid, if that is not simply reaching the end.
    /// Whoever needs all the data must check this once `valid` is false: the
    /// rest of it could not be read.
    fn error(&self) -> Option<Unreadable>;
}

impl<I: KvIterator + ?Sized> KvIterator for Box<I> {
    fn next(&mut self) {
        (**self).next()
    }
    fn rewind(&mut self) {
        (**self).rewind()
    }
    fn seek(&mut self, key: &[u8]) {
        (**self).seek(key)
    }
    fn key(&self) -> &[u8] {
        (**self).key()
    }
    fn value(&self) -> ValueStruct<'_> {
        (**self).value()
    }
    fn valid(&self) -> bool {
        (**self).valid()
    }
    fn error(&self) -> Option<Unreadable> {
        (**self).error()
    }
}

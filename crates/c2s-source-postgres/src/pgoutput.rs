//! Reads the messages of Postgres' `pgoutput` logical decoding format, version 1.
//! Only what a table's changes need is kept.

/// A value of a row, as text.
#[derive(Clone, Debug, PartialEq)]
pub enum Cell {
    Null,
    /// A large value that did not change, which the stream leaves out.
    Unchanged,
    Text(String),
}

pub type Tuple = Vec<Cell>;

#[derive(Debug, PartialEq)]
pub enum Message {
    Commit {
        end_lsn: u64,
    },
    /// What a table's columns are called, which tuples refer to by position.
    Relation {
        id: u32,
        columns: Vec<String>,
    },
    Insert {
        relation: u32,
        new: Tuple,
    },
    Update {
        relation: u32,
        /// The old key, or the old row, when it was sent.
        old: Option<Tuple>,
        new: Tuple,
    },
    Delete {
        relation: u32,
        old: Tuple,
    },
    Truncate,
    /// Begin, types, origins and the like.
    Other,
}

struct Reader<'a> {
    data: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let end = self.at.checked_add(n).filter(|e| *e <= self.data.len());
        let end = end.ok_or("a message ends early")?;
        let bytes = &self.data[self.at..end];
        self.at = end;
        Ok(bytes)
    }

    fn byte(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }

    fn i16(&mut self) -> Result<i16, String> {
        Ok(i16::from_be_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }

    /// Text that ends with a zero byte.
    fn cstring(&mut self) -> Result<String, String> {
        let rest = &self.data[self.at..];
        let end = rest
            .iter()
            .position(|b| *b == 0)
            .ok_or("a name does not end")?;
        let text = String::from_utf8_lossy(&rest[..end]).into_owned();
        self.at += end + 1;
        Ok(text)
    }

    fn tuple(&mut self) -> Result<Tuple, String> {
        let columns = self.i16()?;
        (0..columns.max(0))
            .map(|_| match self.byte()? {
                b'n' => Ok(Cell::Null),
                b'u' => Ok(Cell::Unchanged),
                b't' => {
                    let length = self.u32()? as usize;
                    let text = String::from_utf8_lossy(self.take(length)?).into_owned();
                    Ok(Cell::Text(text))
                }
                other => Err(format!("a column has the unknown form {:?}", other as char)),
            })
            .collect()
    }
}

pub fn decode(data: &[u8]) -> Result<Message, String> {
    let mut r = Reader { data, at: 0 };
    match r.byte()? {
        b'C' => {
            r.byte()?; // flags
            r.u64()?; // the commit's own position
            Ok(Message::Commit { end_lsn: r.u64()? })
        }
        b'R' => {
            let id = r.u32()?;
            r.cstring()?; // schema
            r.cstring()?; // table
            r.byte()?; // replica identity
            let count = r.i16()?;
            let columns = (0..count.max(0))
                .map(|_| {
                    r.byte()?; // flags
                    let name = r.cstring()?;
                    r.u32()?; // type
                    r.u32()?; // modifier
                    Ok(name)
                })
                .collect::<Result<_, String>>()?;
            Ok(Message::Relation { id, columns })
        }
        b'I' => {
            let relation = r.u32()?;
            r.byte()?; // 'N'
            Ok(Message::Insert {
                relation,
                new: r.tuple()?,
            })
        }
        b'U' => {
            let relation = r.u32()?;
            let mut old = None;
            let mut kind = r.byte()?;
            if kind == b'K' || kind == b'O' {
                old = Some(r.tuple()?);
                kind = r.byte()?;
            }
            if kind != b'N' {
                return Err("an update has no new row".into());
            }
            Ok(Message::Update {
                relation,
                old,
                new: r.tuple()?,
            })
        }
        b'D' => {
            let relation = r.u32()?;
            r.byte()?; // 'K' or 'O'
            Ok(Message::Delete {
                relation,
                old: r.tuple()?,
            })
        }
        b'T' => Ok(Message::Truncate),
        _ => Ok(Message::Other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(s: &str) -> Vec<u8> {
        let mut out = vec![b't'];
        out.extend((s.len() as u32).to_be_bytes());
        out.extend(s.as_bytes());
        out
    }

    fn tuple(cells: &[Vec<u8>]) -> Vec<u8> {
        let mut out = (cells.len() as i16).to_be_bytes().to_vec();
        for c in cells {
            out.extend(c);
        }
        out
    }

    #[test]
    fn a_relation_names_its_columns() {
        let mut m = vec![b'R'];
        m.extend(16385u32.to_be_bytes());
        m.extend(b"public\0docs\0");
        m.push(b'd');
        m.extend(2i16.to_be_bytes());
        for name in ["id", "doc"] {
            m.push(1);
            m.extend(name.as_bytes());
            m.push(0);
            m.extend(25u32.to_be_bytes());
            m.extend((-1i32).to_be_bytes());
        }
        assert_eq!(
            decode(&m).unwrap(),
            Message::Relation {
                id: 16385,
                columns: vec!["id".into(), "doc".into()]
            }
        );
    }

    #[test]
    fn an_insert_has_its_values_as_text() {
        let mut m = vec![b'I'];
        m.extend(7u32.to_be_bytes());
        m.push(b'N');
        m.extend(tuple(&[text("a"), text(r#"{"n": 1}"#), vec![b'n']]));
        assert_eq!(
            decode(&m).unwrap(),
            Message::Insert {
                relation: 7,
                new: vec![
                    Cell::Text("a".into()),
                    Cell::Text(r#"{"n": 1}"#.into()),
                    Cell::Null
                ]
            }
        );
    }

    #[test]
    fn an_update_may_bring_the_old_key_and_leave_a_large_value_out() {
        let mut m = vec![b'U'];
        m.extend(7u32.to_be_bytes());
        m.push(b'K');
        m.extend(tuple(&[text("a"), vec![b'n']]));
        m.push(b'N');
        m.extend(tuple(&[text("b"), vec![b'u']]));
        assert_eq!(
            decode(&m).unwrap(),
            Message::Update {
                relation: 7,
                old: Some(vec![Cell::Text("a".into()), Cell::Null]),
                new: vec![Cell::Text("b".into()), Cell::Unchanged]
            }
        );
        let mut plain = vec![b'U'];
        plain.extend(7u32.to_be_bytes());
        plain.push(b'N');
        plain.extend(tuple(&[text("a")]));
        assert!(matches!(
            decode(&plain).unwrap(),
            Message::Update { old: None, .. }
        ));
    }

    #[test]
    fn a_delete_and_a_commit_are_read() {
        let mut d = vec![b'D'];
        d.extend(7u32.to_be_bytes());
        d.push(b'K');
        d.extend(tuple(&[text("a")]));
        assert_eq!(
            decode(&d).unwrap(),
            Message::Delete {
                relation: 7,
                old: vec![Cell::Text("a".into())]
            }
        );
        let mut c = vec![b'C', 0];
        c.extend(100u64.to_be_bytes());
        c.extend(200u64.to_be_bytes());
        c.extend(0u64.to_be_bytes());
        assert_eq!(decode(&c).unwrap(), Message::Commit { end_lsn: 200 });
    }

    #[test]
    fn a_message_that_ends_early_is_an_error_not_a_panic() {
        assert!(decode(&[b'I', 0, 0]).is_err());
        assert!(decode(&[]).is_err());
        assert_eq!(decode(b"B").unwrap(), Message::Other);
        assert_eq!(decode(b"T").unwrap(), Message::Truncate);
    }
}

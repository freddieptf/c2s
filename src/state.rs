use async_trait::async_trait;
use chrono::Utc;
use log::info;
use rusqlite::{params, OptionalExtension};
use std::fmt::format;
use std::sync::{Arc, Mutex};
use std::{collections::HashMap, fmt};

use crate::change_log::{BulkDocRequest, Client, DocRef, Event};

#[derive(Debug)]
pub struct DbError {
    details: String,
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.details)
    }
}

impl From<rusqlite::Error> for DbError {
    fn from(value: rusqlite::Error) -> Self {
        DbError {
            details: format!("{}", value),
        }
    }
}

impl From<serde_json::Error> for DbError {
    fn from(value: serde_json::Error) -> Self {
        DbError {
            details: format!("{}", value),
        }
    }
}

#[async_trait]
pub trait Database: Send + Sync + 'static {
    async fn set_sequence(&self, id: &str, seq: &str) -> Result<(), DbError>;

    async fn get_sequence(&self, id: &str) -> Result<Option<String>, DbError>;

    async fn save_batch(
        &self,
        log_id: &str,
        batch_seq: u64,
        feed_id: &str,
        feed_seq: &str,
        items: Vec<Event>,
    ) -> Result<(), DbError>;

    async fn get_batch(&self, batch_seq: u64, feed_id: &str) -> Result<Vec<DocRef>, DbError>;

    async fn cache_docs(&self, batch_seq: u64, feed_id: &str) -> Result<(), DbError>;

    async fn save_docs(&self, docs: Vec<serde_json::Value>) -> Result<(), DbError>;

    async fn upsert(
        &self,
        table_name: &str,
        batch_seq: u64,
        feed_id: &str,
        cols: &Vec<Col>,
    ) -> Result<(), DbError>;

    async fn create_table(&self, table_name: &str, cols: &Vec<Col>) -> Result<(), DbError>;

    async fn delete_docs(&self, log_seq: u64) -> Result<(), DbError>;
}

pub struct Col {
    pub expr: String,
    pub name: String,
}

pub struct Sqlite {
    conn: Mutex<rusqlite::Connection>,
    client: Arc<Client>,
}

impl Sqlite {
    pub async fn init(conn: rusqlite::Connection, client: Arc<Client>) -> Result<Self, DbError> {
        conn.execute_batch("
            BEGIN;
            CREATE TABLE IF NOT EXISTS sequences (id TEXT PRIMARY KEY, seq TEXT, last_modified TIMESTAMP);
            CREATE TABLE IF NOT EXISTS log (
                id TEXT, 
                rev TEXT,
                deleted BOOLEAN,
                feed_id TEXT, 
                batch_seq INTEGER,
                inserted_at TIMESTAMP,
                PRIMARY KEY(id, rev)
            );
            CREATE TABLE IF NOT EXISTS doc (
                id TEXT,
                rev TEXT,
                event_time INTEGER, 
                doc JSON,
                PRIMARY KEY (id, rev),
                FOREIGN KEY (id, rev) REFERENCES log(id, rev)
            );
            COMMIT;")?;
        Ok(Sqlite {
            conn: Mutex::new(conn),
            client,
        })
    }

    async fn batch_count(&self, seq: u64, feed_id: &str) -> rusqlite::Result<(u64, u64)> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT COUNT(log.id), COUNT(docs.id) FROM log log LEFT OUTER JOIN doc docs ON log.id=docs.id AND log.rev=docs.rev WHERE log.batch_seq = ?1 AND log.feed_id = ?2", 
            params![seq, feed_id], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
    }
}
#[async_trait]
impl Database for Sqlite {
    async fn set_sequence(&self, id: &str, seq: &str) -> Result<(), DbError> {
        let conn = self.conn.lock().unwrap();
        let _ = conn.execute(
            "INSERT INTO sequences VALUES(?1, ?2, ?3) ON CONFLICT DO UPDATE SET seq = EXCLUDED.seq, last_modified = EXCLUDED.last_modified;", 
            params![id, seq, Utc::now().timestamp_millis()]
        ).map(|_| ())?;
        Ok(())
    }

    async fn get_sequence(&self, id: &str) -> Result<Option<String>, DbError> {
        let conn = self.conn.lock().unwrap();
        let result = conn
            .query_row(
                "SELECT seq from sequences WHERE id=?1",
                params!(id),
                |row| row.get(0),
            )
            .optional()?;
        Ok(Some(result.unwrap_or("0".to_string())))
    }

    async fn save_batch(
        &self,
        log_id: &str,
        batch_seq: u64,
        feed_id: &str,
        feed_seq: &str,
        items: Vec<Event>,
    ) -> Result<(), DbError> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let last_modified: i64 = Utc::now().timestamp_millis();
        {
            let mut chg_stmt = tx.prepare("INSERT INTO log (id, rev, deleted, feed_id, batch_seq, inserted_at) VALUES(?1, ?2, ?3, ?4, ?5, ?6)")?;
            for event in items {
                chg_stmt.execute(params![
                    event.id,
                    event.changes[0].rev.clone(),
                    event.deleted,
                    feed_id,
                    batch_seq,
                    last_modified
                ])?;
            }
        }
        {
            let mut stmt = tx.prepare("INSERT INTO sequences VALUES(?1, ?2, ?3) ON CONFLICT DO UPDATE SET seq = EXCLUDED.seq, last_modified = EXCLUDED.last_modified;")?;
            stmt.execute(params![feed_id, feed_seq, last_modified])?;
            stmt.execute(params![log_id, batch_seq, last_modified])?;
        }
        tx.commit()?;
        Ok(())
    }

    async fn get_batch(&self, batch_seq: u64, feed_id: &str) -> Result<Vec<DocRef>, DbError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt =
            conn.prepare("SELECT id, rev FROM log WHERE batch_seq = ?1 AND feed_id = ?2")?;
        let rows = stmt.query_map(params![batch_seq, feed_id], |row| {
            Ok(DocRef {
                id: row.get(0)?,
                rev: row.get(1)?,
            })
        })?;
        let mut results = Vec::new();
        for result in rows {
            results.push(result?);
        }
        Ok(results)
    }

    async fn cache_docs(&self, batch_seq: u64, feed_id: &str) -> Result<(), DbError> {
        let (log_count, doc_count) = self.batch_count(batch_seq, feed_id).await?;
        if log_count == doc_count {
            return Ok(());
        }
        let doc_refs = self.get_batch(batch_seq, feed_id).await?;
        let docs = self
            .client
            .get_docs(BulkDocRequest { docs: doc_refs })
            .await
            .map_err(|e| DbError {
                details: format!("{}", e),
            })?;
        self.save_docs(docs).await
    }

    async fn save_docs(&self, docs: Vec<serde_json::Value>) -> Result<(), DbError> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        {
            let mut stmt = tx.prepare("INSERT INTO doc VALUES(?1, ?2, ?3, ?4)")?;
            for doc in docs {
                stmt.execute(params![
                    doc["_id"].as_str().unwrap(),
                    doc["_rev"].as_str().unwrap(),
                    doc["reported_date"].as_i64().unwrap(),
                    serde_json::to_string(&doc)?,
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    async fn upsert(
        &self,
        table_name: &str,
        batch_seq: u64,
        feed_id: &str,
        cols: &Vec<Col>,
    ) -> Result<(), DbError> {
        let col_names: Vec<String> = cols.iter().map(|c| c.name.clone()).collect();
        let col_exprs: Vec<String> = cols.iter().map(|c| c.expr.clone()).collect();
        let excluded: Vec<String> = cols
            .iter()
            .map(|c| format!("{}=EXCLUDED.{}", &c.name, &c.name))
            .collect();

        let delete_query = format!(
            r#"
            WITH ordered_log AS (
                SELECT 
                    *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY rowid DESC) AS n 
                FROM 
                    log
                WHERE
                    batch_seq={batch_seq} AND feed_id='{feed_id}'
            )
            DELETE FROM 
                {table_name} 
            WHERE id IN (
                SELECT id FROM ordered_log WHERE deleted is true AND n=1
            );
            "#
        );
        let upsert = format!(
            r#"
            WITH ordered_log AS (
                SELECT 
                    *, 
                    row_number() OVER (PARTITION BY id ORDER BY rowid DESC) AS n 
                FROM 
                    log
                WHERE
                    batch_seq={batch_seq} AND feed_id='{feed_id}'
            )
            INSERT INTO {table_name} ({}) 
                SELECT 
                    {} 
                FROM 
                    ordered_log l
                LEFT OUTER JOIN 
                    doc d
                ON 
                    l.id=d.id
                WHERE
                    l.deleted is not true AND l.n=1
            ON CONFLICT DO UPDATE SET {};
            "#,
            col_names.join(", "),
            col_exprs.join(", "),
            excluded.join(", ")
        );

        let conn = self.conn.lock().unwrap();
        conn.execute_batch(&format!("BEGIN; {} {} COMMIT;", delete_query, upsert))?;
        Ok(())
    }

    async fn create_table(&self, table_name: &str, cols: &Vec<Col>) -> Result<(), DbError> {
        let cols: Vec<String> = cols.iter().map(|c| format!("{} TEXT", &c.name)).collect();
        let q = format!(
            "CREATE TABLE IF NOT EXISTS {} ({}, PRIMARY KEY(id))",
            table_name,
            cols.join(", ")
        );
        let conn = self.conn.lock().unwrap();
        let _ = conn.execute(&q, params![])?;
        Ok(())
    }

    async fn delete_docs(&self, log_seq: u64) -> Result<(), DbError> {
        todo!()
    }
}

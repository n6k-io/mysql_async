// Copyright (c) 2026 mysql_async contributors
//
// Licensed under the Apache License, Version 2.0
// <LICENSE-APACHE or http://www.apache.org/licenses/LICENSE-2.0> or the MIT
// license <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. All files in the project carrying such notice may not be copied,
// modified, or distributed except according to those terms.

use std::{num::NonZeroU32, sync::Arc};

use mysql_common::named_params::ParsedNamedParams;

use crate::{
    conn::routines::{FetchCursorRoutine, OpenCursorRoutine, PrepareRoutine},
    error::*,
    Column, Conn, Params, Statement,
};

/// Read-only server-side cursor (see [`Queryable::open_cursor`][crate::prelude::Queryable::open_cursor]).
///
/// Cursor is only valid for the connection that opened it. Don't rely on it after the end of the
/// transaction it was opened in: MySql documents its cursors as non-holdable.
#[derive(Debug)]
pub struct Cursor {
    pub(super) stmt: Statement,
}

impl Cursor {
    /// Returned columns.
    pub fn columns(&self) -> Arc<[Column]> {
        self.stmt.columns()
    }
}

impl Conn {
    /// Helper, that prepares the given query and opens a cursor for it.
    pub(super) async fn open_cursor_for(&mut self, query: &[u8], params: Params) -> Result<Cursor> {
        // The parser takes `\` for an escape, even if the session has `NO_BACKSLASH_ESCAPES`, so it may
        // find names within literals. Without params there are none to look for.
        let parsed = match &params {
            Params::Empty => None,
            _ => Some(ParsedNamedParams::parse(query)?),
        };
        let query = parsed.as_ref().map_or(query, |parsed| parsed.query());
        let named_params: Vec<Vec<u8>> = parsed
            .iter()
            .flat_map(|parsed| parsed.params())
            .map(|name| name.as_ref().to_vec())
            .collect();
        let params =
            params.into_values(Some(named_params.as_slice()).filter(|names| !names.is_empty()))?;
        if params.len() > MAX_STATEMENT_PARAMS {
            return Err(DriverError::StmtParamsNumberExceedsLimit {
                supplied: params.len(),
            }
            .into());
        }

        let inner = self.routine(PrepareRoutine::new(query.into())).await?;
        let stmt = Statement::new(inner, named_params);

        if usize::from(stmt.num_params()) != params.len() {
            self.close_statement(stmt.id()).await?;
            return Err(DriverError::StmtParamsMismatch {
                required: stmt.num_params(),
                supplied: params.len(),
            }
            .into());
        }

        // MySql 8.0 and 8.4 crash if a cursor is requested for EXPLAIN, that has no columns here.
        if stmt.num_columns() == 0 {
            self.close_statement(stmt.id()).await?;
            return Err(DriverError::CursorNotOpened.into());
        }

        match self.routine(OpenCursorRoutine::new(&stmt, params)).await {
            Ok(true) => Ok(Cursor { stmt }),
            Ok(false) => {
                self.close_cursor_statement(&stmt).await?;
                Err(DriverError::CursorNotOpened.into())
            }
            Err(error) if error.is_fatal() => Err(error),
            Err(error) => {
                self.close_cursor_statement(&stmt).await?;
                Err(error)
            }
        }
    }

    /// Helper, that performs `COM_STMT_FETCH`.
    pub(super) async fn fetch_rows(&mut self, cursor: &Cursor, count: NonZeroU32) -> Result<()> {
        self.routine(FetchCursorRoutine::new(&cursor.stmt, count))
            .await
    }

    /// Helper, that closes the statement even if the pending result contains an error.
    pub(super) async fn close_cursor_statement(&mut self, stmt: &Statement) -> Result<()> {
        let dropped = self.drop_result().await;
        if matches!(&dropped, Err(error) if error.is_fatal()) {
            return dropped;
        }
        self.close_statement(stmt.id()).await?;
        dropped
    }
}

#[cfg(test)]
mod test {
    use std::num::NonZeroU32;

    use crate::{
        prelude::*, test_misc::get_opts, Conn, Cursor, DriverError, Error, OptsBuilder, TxOpts,
        Value,
    };

    const NUMBERS: &str = "SELECT id, REPEAT('x', 100) FROM (
            SELECT 1 + a.n + 4 * b.n + 16 * c.n + 64 * d.n AS id
            FROM (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3) a,
                 (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3) b,
                 (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3) c,
                 (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3) d
        ) numbers WHERE id <= ? ORDER BY id";

    fn opts() -> [OptsBuilder; 2] {
        [true, false].map(|deprecate_eof| get_opts().deprecate_eof(deprecate_eof))
    }

    async fn fetch(conn: &mut Conn, cursor: &mut Cursor, count: u32) -> crate::Result<Vec<u32>> {
        let count = NonZeroU32::new(count).unwrap();
        let rows: Vec<(u32, String)> = conn
            .fetch_cursor(cursor, count)
            .await?
            .collect_and_drop()
            .await?;
        assert!(rows.iter().all(|(_, text)| text.len() == 100));
        Ok(rows.into_iter().map(|(id, _)| id).collect())
    }

    async fn open_statements(conn: &mut Conn) -> crate::Result<i64> {
        let sql = "SHOW SESSION STATUS WHERE Variable_name IN \
                   ('Com_stmt_prepare', 'Com_stmt_close')";
        let counters: Vec<(String, i64)> = conn.query(sql).await?;
        Ok(counters
            .into_iter()
            .map(|(name, count)| match name.as_str() {
                "Com_stmt_prepare" => count,
                _ => -count,
            })
            .sum())
    }

    #[tokio::test]
    async fn cursors_of_one_query_are_fetched_in_turns() -> crate::Result<()> {
        for opts in opts() {
            let mut conn = Conn::new(opts).await?;
            let mut a = conn.open_cursor(NUMBERS, (250,)).await?;
            let mut b = conn.open_cursor(NUMBERS, (120,)).await?;
            assert_eq!(a.columns().len(), 2);

            let (mut of_a, mut of_b) = (Vec::new(), Vec::new());
            for _ in 0..3 {
                of_a.extend(fetch(&mut conn, &mut a, 100).await?);
                let one: Option<u32> = conn.query_first("SELECT 1").await?;
                assert_eq!(one, Some(1));
                of_b.extend(fetch(&mut conn, &mut b, 50).await?);
            }
            assert_eq!(of_a, (1..=250).collect::<Vec<_>>());
            assert_eq!(of_b, (1..=120).collect::<Vec<_>>());

            conn.close_cursor(a).await?;
            conn.close_cursor(b).await?;
            assert_eq!(open_statements(&mut conn).await?, 0);
            conn.disconnect().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn last_fetch_gives_fewer_rows_than_asked() -> crate::Result<()> {
        for opts in opts() {
            let mut conn = Conn::new(opts).await?;
            let mut cursor = conn.open_cursor(NUMBERS, (20,)).await?;
            for expected in [10, 10, 0] {
                assert_eq!(fetch(&mut conn, &mut cursor, 10).await?.len(), expected);
            }
            conn.close_cursor(cursor).await?;

            let none = "SELECT 1, 'x' FROM DUAL WHERE FALSE";
            let mut cursor = conn.open_cursor(none, ()).await?;
            assert!(fetch(&mut conn, &mut cursor, 10).await?.is_empty());
            conn.close_cursor(cursor).await?;
            conn.disconnect().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn abandoned_fetch_leaves_the_connection_usable() -> crate::Result<()> {
        for opts in opts() {
            let mut conn = Conn::new(opts).await?;
            let mut cursor = conn.open_cursor(NUMBERS, (30,)).await?;
            let mut rows = conn
                .fetch_cursor(&mut cursor, NonZeroU32::new(10).unwrap())
                .await?;
            assert!(rows.next().await?.is_some());
            drop(rows);
            let one: Option<u32> = conn.query_first("SELECT 1").await?;
            assert_eq!(one, Some(1));
            let next = fetch(&mut conn, &mut cursor, 10).await?;
            assert_eq!(next, (11..=20).collect::<Vec<_>>());
            conn.close_cursor(cursor).await?;
            conn.disconnect().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn failed_open_leaves_no_statement() -> crate::Result<()> {
        for opts in opts() {
            let mut conn = Conn::new(opts).await?;
            let failing = "SELECT EXP(n.a) FROM (SELECT 1 a UNION ALL SELECT 100000) n";
            let error = conn.open_cursor(failing, ()).await.unwrap_err();
            assert!(
                matches!(&error, Error::Server(e) if e.code == 1690),
                "{error}"
            );

            let error = conn.open_cursor(NUMBERS, ()).await.unwrap_err();
            assert!(
                matches!(error, Error::Driver(DriverError::StmtParamsMismatch { .. })),
                "{error}"
            );
            assert_eq!(open_statements(&mut conn).await?, 0);
            conn.disconnect().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn statement_without_a_cursor_is_an_error() -> crate::Result<()> {
        for opts in opts() {
            let mut conn = Conn::new(opts).await?;
            conn.query_drop("DROP PROCEDURE IF EXISTS cursor_test_proc")
                .await?;
            conn.query_drop(
                "CREATE PROCEDURE cursor_test_proc() \
                 BEGIN SELECT 1 FROM DUAL WHERE FALSE; SELECT 2; END",
            )
            .await?;
            // Leaves a stale `SERVER_STATUS_CURSOR_EXISTS` in the connection status.
            let open = conn.open_cursor("SELECT 1", ()).await?;

            for query in ["SET @a = 1", "CALL cursor_test_proc()", "EXPLAIN SELECT 1"] {
                let error = conn.open_cursor(query, ()).await.unwrap_err();
                assert!(
                    matches!(error, Error::Driver(DriverError::CursorNotOpened)),
                    "{query}: {error}"
                );
                let one: Option<u32> = conn.query_first("SELECT 1").await?;
                assert_eq!(one, Some(1), "{query}");
            }

            conn.close_cursor(open).await?;
            assert_eq!(open_statements(&mut conn).await?, 0);
            conn.query_drop("DROP PROCEDURE cursor_test_proc").await?;
            conn.disconnect().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn cursor_works_within_a_transaction() -> crate::Result<()> {
        for opts in opts() {
            let mut conn = Conn::new(opts).await?;
            conn.query_drop("CREATE TEMPORARY TABLE cursor_test (id INT) ENGINE = InnoDB")
                .await?;
            conn.query_drop("INSERT INTO cursor_test VALUES (1), (2), (3)")
                .await?;
            let count = NonZeroU32::new(2).unwrap();

            let mut tx = conn.start_transaction(TxOpts::default()).await?;
            let mut cursor = tx.open_cursor("SELECT id FROM cursor_test", ()).await?;
            let rows: Vec<u32> = tx
                .fetch_cursor(&mut cursor, count)
                .await?
                .collect_and_drop()
                .await?;
            assert_eq!(rows, [1, 2]);
            tx.close_cursor(cursor).await?;
            tx.commit().await?;
            conn.disconnect().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn result_metadata_may_be_skipped() -> crate::Result<()> {
        for opts in opts() {
            let mut conn = Conn::new(opts).await?;
            let query = "SELECT 1 UNION ALL SELECT 2";
            for _ in 0..2 {
                let rows: Vec<u32> = conn.exec(query, ()).await?;
                assert_eq!(rows, [1, 2]);
            }
            let mut cursor = conn.open_cursor(query, ()).await?;
            let rows: Vec<u32> = conn
                .fetch_cursor(&mut cursor, NonZeroU32::new(10).unwrap())
                .await?
                .collect_and_drop()
                .await?;
            assert_eq!(rows, [1, 2]);
            conn.close_cursor(cursor).await?;
            conn.disconnect().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn close_sends_the_command_despite_a_pending_error() -> crate::Result<()> {
        for opts in opts() {
            let mut conn = Conn::new(opts).await?;
            let mut cursor = conn.open_cursor(NUMBERS, (5,)).await?;
            assert_eq!(fetch(&mut conn, &mut cursor, 10).await?.len(), 5);
            drop(
                conn.fetch_cursor(&mut cursor, NonZeroU32::new(10).unwrap())
                    .await?,
            );
            let error = conn.close_cursor(cursor).await.unwrap_err();
            assert!(
                matches!(&error, Error::Server(e) if e.code == 1421),
                "{error}"
            );
            assert_eq!(open_statements(&mut conn).await?, 0);
            conn.disconnect().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn fetch_after_the_last_row_is_an_error() -> crate::Result<()> {
        for opts in opts() {
            let mut conn = Conn::new(opts).await?;
            let mut cursor = conn.open_cursor(NUMBERS, (5,)).await?;
            assert_eq!(fetch(&mut conn, &mut cursor, 10).await?.len(), 5);
            let error = fetch(&mut conn, &mut cursor, 10).await.unwrap_err();
            assert!(
                matches!(&error, Error::Server(e) if e.code == 1421),
                "{error}"
            );
            conn.close_cursor(cursor).await?;
            conn.disconnect().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn query_without_params_is_sent_as_is() -> crate::Result<()> {
        for opts in opts() {
            let mut conn = Conn::new(opts).await?;
            conn.query_drop("SET sql_mode = 'NO_BACKSLASH_ESCAPES'")
                .await?;
            let mut cursor = conn.open_cursor(r"SELECT 'a\', ':b'", ()).await?;
            let row: Vec<(String, String)> = conn
                .fetch_cursor(&mut cursor, NonZeroU32::MIN)
                .await?
                .collect_and_drop()
                .await?;
            assert_eq!(row, [(r"a\".to_owned(), ":b".to_owned())]);
            conn.close_cursor(cursor).await?;
            conn.disconnect().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn params_may_be_named_or_long() -> crate::Result<()> {
        for opts in opts() {
            let mut conn = Conn::new(opts).await?;
            let mut cursor = conn
                .open_cursor("SELECT :a + :b, :a", params! { "a" => 1, "b" => 2 })
                .await?;
            let row: Vec<(i64, i64)> = conn
                .fetch_cursor(&mut cursor, NonZeroU32::MIN)
                .await?
                .collect_and_drop()
                .await?;
            assert_eq!(row, [(3, 1)]);
            conn.close_cursor(cursor).await?;

            let long = Value::Bytes(vec![b'x'; 17 << 20]);
            let mut cursor = conn.open_cursor("SELECT LENGTH(?)", (long,)).await?;
            let row: Vec<u64> = conn
                .fetch_cursor(&mut cursor, NonZeroU32::MIN)
                .await?
                .collect_and_drop()
                .await?;
            assert_eq!(row, [17 << 20]);
            conn.close_cursor(cursor).await?;
            conn.disconnect().await?;
        }
        Ok(())
    }
}

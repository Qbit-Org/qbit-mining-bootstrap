//! Whether an older binary may run on a database that has a migration: one
//! declaration for every native migration after 006 (#981). Nothing reads
//! the table at runtime; the tests below hold it to the migrations' own SQL
//! and to `NATIVE_CAPABILITIES`.
//!
//! The runtime rule is `require_schema_version`'s, and this table must never
//! change it: a start, and `migrate`, accept a recorded migration the binary
//! does not know, with a warning. Three documented procedures depend on
//! that. A database is migrated while frontends of the previous release
//! serve; a binary rollback replaces the binaries and leaves the schema as
//! it is; and a dual-writer pair migrates both nodes' databases before
//! either node's binary changes. A binary is refused only through a
//! capability it does not know (`require_known_capabilities`,
//! `migrate_schema`). So each migration's author decides whether older
//! binaries are refused or may run, and writes the decision here.

// Read by the tests below alone.
#![cfg_attr(not(test), allow(dead_code))]

/// What a migration means for the older binaries: every native binary that
/// lacks the migration, which is every release before the one that added
/// it. Each of them may be serving while `migrate` applies the migration,
/// and each is a binary a rollback may start on the migrated database.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OlderBinaries {
    /// Older binaries are refused. The migration's SQL declares this
    /// capability in `qbit_prism_schema_capabilities`, and a binary whose
    /// `NATIVE_CAPABILITIES` lacks it refuses the database at connect and at
    /// migrate. Choose it when a binary without the migration would
    /// misread, corrupt or lose what the migrated database holds. It costs
    /// the release the procedures the module doc names: older frontends are
    /// stopped before the migration, not replaced after it, and the
    /// previous release's binaries no longer start on the migrated
    /// database, so its release notes say so. The capability must be one
    /// this release's binaries understand: add it to `NATIVE_CAPABILITIES`
    /// with the migration.
    Fenced(&'static str),
    /// Older binaries may run on a database that has the migration, for the
    /// reason given: one sentence an operator can act on, which names the
    /// releases that lack the migration and whatever the migration's header
    /// asks of them. The SQL declares no capability.
    Safe(&'static str),
}

use OlderBinaries::{Fenced, Safe};

/// The declaration of every migration after 006 in `NATIVE_MIGRATIONS`, in
/// its order. A new migration is added here with its file: decide whether a
/// binary without it may serve on the migrated database, and write `Fenced`
/// or `Safe` accordingly. 7 to 24 are in every native release, from
/// 3.0.0-rc.1 on, so no released binary is older than they are; 25 arrived
/// in 3.0.0-rc.2, 26 in 3.0.0-rc.5, 27, 28 and 31 in 3.1.0-rc.1 and 32 in
/// 3.1.1.
pub(super) const OLDER_BINARIES: &[(i32, OlderBinaries)] = &[
    (
        7,
        Safe("Every native release has it, so no released binary is older: its candidate outbox columns are nullable, and the runner refuses to reach it while a pre-007 pending row is left."),
    ),
    (
        8,
        Safe("Every native release has it, so no released binary is older; its header has every older frontend stopped before the cutover, and nothing refuses one that is not."),
    ),
    (
        9,
        Safe("Every native release has it, so no released binary is older; a build before it must stay stopped, because its unchecked nextval cannot coexist with the session sequence's CYCLE, and nothing refuses it."),
    ),
    (
        10,
        Safe("Every native release has it, so no released binary is older: it adds a nullable column that a trigger stamps, and a journal table an older binary never names."),
    ),
    (11, Fenced("candidate_offer_lifecycle")),
    (12, Fenced("instance_offer_startup")),
    (
        13,
        Safe("Every native release has it, so no released binary is older: it creates and drops indexes of the share ledger and nothing else, which changes no statement's result."),
    ),
    (
        14,
        Safe("Every native release has it, so no released binary is older: it adds the policy-transition journal, which an older binary never names."),
    ),
    (15, Fenced("candidate_orphan_disposition")),
    (
        16,
        Safe("Every native release has it, so no released binary is older: an older frontend keeps landing blocks without naming the solver columns, which a trigger fills at insertion."),
    ),
    (
        17,
        Safe("Every native release has it, so no released binary is older; the conversion is one-way, and its header says nothing for a binary without it."),
    ),
    (18, Fenced("chain_observation_epoch")),
    (
        19,
        Safe("Every native release has it, so no released binary is older: a binary that does not know the signing-transition journal never reads or writes it."),
    ),
    (
        20,
        Safe("Every native release has it, so no released binary is older: a binary that does not know the payout-divergence tables never reads or writes them."),
    ),
    (21, Fenced("candidate_claim_observed_lease")),
    (22, Fenced("fanout_claim_observed_lease")),
    (23, Fenced("block_submission_hold")),
    (
        24,
        Safe("Every native release has it, so no released binary is older: a binary that does not know the fanout lane's index never reads it."),
    ),
    (
        25,
        Safe("3.0.0-rc.1 lacks it: the validator it replaces changes no stored row or format, and that binary reads the corrected report."),
    ),
    (
        26,
        Safe("Every release before 3.0.0-rc.5 lacks it: the report it replaces changes no stored row or format, and those binaries read the same report."),
    ),
    (
        27,
        Safe("Every 3.0 release lacks it: such a binary never names its columns and tables, and their defaults leave its statements' results unchanged until the database is personalised as a dual-writer node; nothing refuses a 3.0 binary on a personalised database until a release declares the personalised capability."),
    ),
    (
        28,
        Safe("Every 3.0 release lacks it: such a binary never names the two cut columns, which are NULL on every row it writes, and no cut means what it meant in 3.0."),
    ),
    (
        31,
        Safe("Every 3.0 release lacks it: it is an index and nothing else, and a binary that does not know the index never reads it."),
    ),
    (
        32,
        Safe("Every release before 3.1.1 lacks it: such a frontend never calls either function and keeps appending with its own statements under the same ORDER_LOCK, and only a backward step of the database's clock while both serve can stamp a share below an earlier one."),
    ),
];

#[cfg(test)]
#[path = "older_binaries_postgres_tests.rs"]
mod postgres_tests;

#[cfg(test)]
mod tests {
    use super::super::{
        native_migration, DECLARED_ELSEWHERE, NATIVE_CAPABILITIES, NATIVE_MIGRATIONS,
    };
    use super::*;
    use std::path::Path;

    /// The table every capability is declared in.
    const CAPABILITY_TABLE: &str = "qbit_prism_schema_capabilities";

    /// What a migration's SQL does with the capability table.
    #[derive(Debug, Default, PartialEq, Eq)]
    struct Scan {
        /// Each `INSERT INTO qbit_prism_schema_capabilities (capability,
        /// capability_value) VALUES ('<name>', <value>)`, in file order.
        declared: Vec<(String, i32)>,
        /// Every other statement that names the table, by the text that
        /// follows the name: none of them is read as a declaration.
        unread: Vec<String>,
    }

    /// `sql` without its comments, in lower case and without white space, so
    /// that a statement reads the same however it is laid out. Comments are
    /// `--` to the end of the line and nested `/* */`, outside a
    /// single-quoted string; a dollar-quoted body is read as code, which a
    /// `DO` block's is.
    fn without_comments_or_space(sql: &str) -> Result<String, String> {
        let mut text = String::with_capacity(sql.len());
        let mut chars = sql.chars().peekable();
        let mut quoted = false;
        while let Some(c) = chars.next() {
            if quoted {
                quoted = c != '\'';
            } else if c == '\'' {
                quoted = true;
            } else if c == '-' && chars.peek() == Some(&'-') {
                for c in chars.by_ref() {
                    if c == '\n' {
                        break;
                    }
                }
                continue;
            } else if c == '/' && chars.peek() == Some(&'*') {
                chars.next();
                let mut depth = 1;
                while depth > 0 {
                    match (chars.next(), chars.peek().copied()) {
                        (Some('*'), Some('/')) => depth -= 1,
                        (Some('/'), Some('*')) => depth += 1,
                        (Some(_), _) => continue,
                        (None, _) => return Err("a block comment never ends".to_owned()),
                    }
                    chars.next();
                }
                continue;
            }
            if !c.is_whitespace() {
                text.extend(c.to_lowercase());
            }
        }
        if quoted {
            return Err("a single-quoted string never ends".to_owned());
        }
        Ok(text)
    }

    /// The declaration that follows the capability table's name in an
    /// `INSERT`: `(capability,capability_value)values('<name>',<value>)`,
    /// one row and no more, or a second row's capability would go unread.
    fn declaration(after: &str) -> Option<(String, i32)> {
        let (name, rest) = after
            .strip_prefix("(capability,capability_value)values('")?
            .split_once("',")?;
        let (value, rest) = rest.split_once(')')?;
        let named = !rest.starts_with(',')
            && !name.is_empty()
            && name
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
        Some((name.to_owned(), value.parse().ok().filter(|_| named)?))
    }

    fn scan(sql: &str) -> Result<Scan, String> {
        let text = without_comments_or_space(sql)?;
        let mut found = Scan::default();
        for (at, name) in text.match_indices(CAPABILITY_TABLE) {
            let after = &text[at + name.len()..];
            let declared = text[..at]
                .ends_with("insertinto")
                .then(|| declaration(after))
                .flatten();
            match declared {
                Some(declared) => found.declared.push(declared),
                None => found.unread.push(after.chars().take(60).collect()),
            }
        }
        Ok(found)
    }

    fn fenced() -> Vec<(i32, &'static str)> {
        OLDER_BINARIES
            .iter()
            .filter_map(|(version, declaration)| match declaration {
                Fenced(capability) => Some((*version, *capability)),
                Safe(_) => None,
            })
            .collect()
    }

    /// A migration added to `NATIVE_MIGRATIONS` without a declaration, or a
    /// declaration left behind by a migration that is gone, fails here.
    #[test]
    fn every_migration_after_006_declares_whether_older_binaries_may_run_on_it() {
        let migrations: Vec<i32> = NATIVE_MIGRATIONS
            .iter()
            .map(|(version, _)| *version)
            .filter(|version| *version > 6)
            .collect();
        let declared: Vec<i32> = OLDER_BINARIES.iter().map(|(version, _)| *version).collect();
        assert_eq!(
            declared, migrations,
            "OLDER_BINARIES holds one declaration for each migration after 006 in NATIVE_MIGRATIONS, in its order: decide whether a binary without the new migration may run on a database that has it, and add Fenced(<capability>) or Safe(<reason>)"
        );
        for (version, declaration) in OLDER_BINARIES {
            if let Safe(reason) = declaration {
                assert!(
                    reason.split_whitespace().count() >= 8 && reason.ends_with('.'),
                    "migration {version}: a Safe reason is a sentence an operator can act on, found {reason:?}"
                );
            }
        }
    }

    /// Nothing else ties `migrations/` to `NATIVE_MIGRATIONS`: a file that
    /// is added and not wired in is never applied, required or declared.
    /// Read at test time, so a new file needs no change here.
    #[test]
    fn every_migration_file_is_a_native_migration() {
        let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
        let mut files: Vec<(i32, String)> = std::fs::read_dir(&directory)
            .unwrap_or_else(|error| panic!("{}: {error}", directory.display()))
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .map(|name| {
                let version = name
                    .strip_suffix(".sql")
                    .and_then(|stem| stem.split_once('_'))
                    .filter(|(number, _)| number.len() == 3)
                    .and_then(|(number, _)| number.parse().ok())
                    .unwrap_or_else(|| {
                        panic!("migrations/{name} is not named <three digits>_<name>.sql")
                    });
                (version, name)
            })
            .collect();
        files.sort();
        let versions: Vec<i32> = files.iter().map(|(version, _)| *version).collect();
        let native: Vec<i32> = NATIVE_MIGRATIONS
            .iter()
            .map(|(version, _)| *version)
            .collect();
        assert_eq!(
            versions, native,
            "every file in migrations/ is in NATIVE_MIGRATIONS under its number, and nothing else is: {files:?}"
        );
        for (version, name) in &files {
            let sql = std::fs::read_to_string(directory.join(name)).unwrap();
            assert!(
                native_migration(*version) == sql,
                "NATIVE_MIGRATIONS applies another file than migrations/{name} as migration {version}"
            );
        }
    }

    /// A fence a binary of this release does not understand would refuse
    /// the release its own database.
    #[test]
    fn a_fencing_capability_is_one_this_release_understands() {
        let fenced = fenced();
        assert!(!fenced.is_empty());
        for (version, capability) in &fenced {
            assert!(
                NATIVE_CAPABILITIES
                    .iter()
                    .any(|(known, _)| known == capability),
                "migration {version} is declared Fenced({capability:?}), which is not in NATIVE_CAPABILITIES: no binary of this release would start on its own database"
            );
            assert_eq!(
                fenced
                    .iter()
                    .filter(|(_, other)| other == capability)
                    .count(),
                1,
                "{capability} fences more than one migration"
            );
        }
    }

    /// Each declaration is what the migration's SQL does: a `Fenced`
    /// migration inserts its capability and no other, at a value this binary
    /// understands, and a `Safe` one inserts none. A migration that names
    /// the capability table in any other statement fails too, so a
    /// declaration the scan cannot read is never taken for none.
    #[test]
    fn each_declaration_is_what_the_migration_declares_in_sql() {
        for (version, declaration) in OLDER_BINARIES {
            let found = scan(native_migration(*version))
                .unwrap_or_else(|error| panic!("migration {version}: {error}"));
            assert!(
                found.unread.is_empty(),
                "migration {version} names {CAPABILITY_TABLE} in a statement that is not read as a capability declaration; teach `scan` the statement before declaring the migration. What follows the name: {:?}",
                found.unread
            );
            match declaration {
                Fenced(capability) => {
                    let [(name, value)] = &found.declared[..] else {
                        panic!(
                            "migration {version} is declared Fenced({capability:?}) and its SQL declares {:?}",
                            found.declared
                        );
                    };
                    assert_eq!(
                        name, capability,
                        "migration {version} is declared Fenced({capability:?}) and its SQL declares {name}"
                    );
                    let understood = NATIVE_CAPABILITIES
                        .iter()
                        .find(|(known, _)| known == capability)
                        .map(|(_, highest)| 1..=*highest);
                    assert!(
                        understood.is_some_and(|understood| understood.contains(value)),
                        "migration {version} declares {name} = {value}, which this binary does not understand"
                    );
                }
                Safe(_) => assert!(
                    found.declared.is_empty(),
                    "migration {version} is declared Safe and its SQL declares {:?}: older binaries are refused through it, so the declaration is Fenced",
                    found.declared
                ),
            }
        }
        // Below the table's range: 006 creates the capability table and
        // declares the storage version, and nothing before it declares one.
        for (version, sql) in NATIVE_MIGRATIONS
            .iter()
            .filter(|(version, _)| *version <= 6)
        {
            let expected = if *version == 6 {
                vec![("candidate_storage_version".to_owned(), 1)]
            } else {
                Vec::new()
            };
            assert_eq!(scan(sql).unwrap().declared, expected, "migration {version}");
        }
    }

    /// Every capability this binary understands is declared by one
    /// migration of the table or named in `DECLARED_ELSEWHERE` with its
    /// declaring site, and by one of the two only.
    #[test]
    fn every_capability_names_where_it_is_declared() {
        let mut understood: Vec<&str> = NATIVE_CAPABILITIES.iter().map(|(name, _)| *name).collect();
        let mut declared: Vec<&str> = fenced()
            .into_iter()
            .map(|(_, capability)| capability)
            .chain(DECLARED_ELSEWHERE.iter().map(|(capability, _)| *capability))
            .collect();
        understood.sort_unstable();
        declared.sort_unstable();
        assert_eq!(
            declared, understood,
            "a capability in NATIVE_CAPABILITIES is declared by a migration whose OLDER_BINARIES entry is Fenced(<it>), or is listed in DECLARED_ELSEWHERE with the place that declares it"
        );
        for (capability, site) in DECLARED_ELSEWHERE {
            assert!(!site.trim().is_empty(), "{capability} names no site");
        }
    }

    /// The scan itself: a declaration is found on one line or several, with
    /// or without the space before the column list and with an `ON
    /// CONFLICT` tail; comments are not statements; and any other statement
    /// that names the table is reported, never skipped.
    #[test]
    fn the_scan_reads_a_declaration_however_it_is_laid_out() {
        let one = |name: &str| vec![(name.to_owned(), 1)];
        let split = "-- INSERT INTO qbit_prism_schema_capabilities (capability, capability_value) VALUES ('in_a_comment', 1);\n\
                     INSERT INTO qbit_prism_schema_capabilities (capability, capability_value)\n\
                     VALUES ('split_across_lines', 1)\n\
                     ON CONFLICT (capability) DO UPDATE\n\
                     SET capability_value = EXCLUDED.capability_value;";
        assert_eq!(
            scan(split).unwrap(),
            Scan {
                declared: one("split_across_lines"),
                unread: Vec::new()
            }
        );
        let close = "/* qbit_prism_schema_capabilities /* nested */ still a comment */\n\
                     insert into qbit_prism_schema_capabilities(capability,capability_value)\n\
                     \tvalues('no_space', 2); SELECT 'it''s -- not a comment';";
        assert_eq!(
            scan(close).unwrap().declared,
            vec![("no_space".to_owned(), 2)]
        );
        assert_eq!(scan(close).unwrap().unread, Vec::<String>::new());
        let in_a_block = "DO $$ BEGIN\n  INSERT INTO qbit_prism_schema_capabilities (capability, capability_value)\n  VALUES ('in_a_do_block', 1);\nEND $$;";
        assert_eq!(scan(in_a_block).unwrap().declared, one("in_a_do_block"));
        for other in [
            "UPDATE qbit_prism_schema_capabilities SET capability_value = 2 WHERE capability = 'raised';",
            "DELETE FROM qbit_prism_schema_capabilities WHERE capability = 'removed';",
            "INSERT INTO qbit_prism_schema_capabilities SELECT 'selected', 1;",
            "INSERT INTO qbit_prism_schema_capabilities (capability, capability_value) VALUES ($1, 1);",
            "INSERT INTO qbit_prism_schema_capabilities (capability, capability_value)\n VALUES ('first_row', 1),\n ('second_row', 1);",
        ] {
            let found = scan(other).unwrap();
            assert!(
                found.declared.is_empty() && found.unread.len() == 1,
                "{other}: {found:?}"
            );
        }
        assert!(scan("SELECT 'unterminated").is_err());
        assert!(scan("/* unterminated").is_err());
        // All eight declarations of 006 to 023, each of which spans two
        // lines or more.
        let declared: Vec<(i32, String)> = NATIVE_MIGRATIONS
            .iter()
            .filter(|(version, _)| *version <= 23)
            .flat_map(|(version, sql)| {
                scan(sql)
                    .unwrap()
                    .declared
                    .into_iter()
                    .map(|(name, _)| (*version, name))
            })
            .collect();
        let expected = [
            (6, "candidate_storage_version"),
            (11, "candidate_offer_lifecycle"),
            (12, "instance_offer_startup"),
            (15, "candidate_orphan_disposition"),
            (18, "chain_observation_epoch"),
            (21, "candidate_claim_observed_lease"),
            (22, "fanout_claim_observed_lease"),
            (23, "block_submission_hold"),
        ]
        .map(|(version, name)| (version, name.to_owned()));
        assert_eq!(declared, expected);
    }
}

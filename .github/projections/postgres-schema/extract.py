"""Extractor for the "postgres-schema" projection.

Replays qrunnr's embedded Postgres migrations (migrations/NNN_*.sql, applied in
file-name order by internal/storage/postgres/migrate.go) and emits the schema
they produce: tables, columns, primary keys, unique constraints, foreign keys
and indexes (including partial indexes such as the claim-path and watchdog
indexes). Each column and index records the migration that introduced it.

Only the DDL statements qrunnr's migrations use are understood: CREATE TABLE,
ALTER TABLE ... ADD COLUMN and CREATE [UNIQUE] INDEX. Anything else is ignored
and listed in the extraction's metadata.
"""

import re
import sys
from urllib.parse import quote

from projections import request, result

MIGRATIONS = re.compile(r"^migrations/[^/]+\.sql$")
IDENT = r'"?([A-Za-z_][A-Za-z0-9_]*)"?'
CREATE_TABLE = re.compile(r"^CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?" + IDENT + r"\s*\((.*)\)\s*$", re.I | re.S)
ADD_COLUMN = re.compile(r"^ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?" + IDENT + r"\s+ADD\s+COLUMN\s+(?:IF\s+NOT\s+EXISTS\s+)?(.*)$", re.I | re.S)
CREATE_INDEX = re.compile(
    r"^CREATE\s+(UNIQUE\s+)?INDEX\s+(?:CONCURRENTLY\s+)?(?:IF\s+NOT\s+EXISTS\s+)?" + IDENT
    + r"\s+ON\s+" + IDENT + r"\s*(?:USING\s+(\w+)\s*)?\((.*?)\)\s*(?:WHERE\s+(.*))?$",
    re.I | re.S,
)
CONSTRAINT_WORDS = {"PRIMARY", "NOT", "NULL", "DEFAULT", "UNIQUE", "REFERENCES", "CHECK", "CONSTRAINT", "GENERATED", "COLLATE"}


def esc(value):
    return quote(value, safe="")


def strip_comments(sql):
    return re.sub(r"--[^\n]*", "", sql)


def statements(sql):
    return [s.strip() for s in strip_comments(sql).split(";") if s.strip()]


def split_top_level(body):
    parts, depth, current = [], 0, []
    for ch in body:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if ch == "," and depth == 0:
            parts.append("".join(current).strip())
            current = []
        else:
            current.append(ch)
    if "".join(current).strip():
        parts.append("".join(current).strip())
    return parts


def normalize(text):
    return re.sub(r"\s+", " ", text.strip())


class Schema:
    def __init__(self):
        self.entities = {}
        self.relationships = {}
        self.tables = {}
        self.ignored = []

    def table_id(self, name):
        return "table:" + name

    def column_id(self, table, column):
        return "column:" + table + "/" + column

    def evidence(self, source):
        return [{"kind": "file", "source": source}]

    def add_table(self, name, source):
        tid = self.table_id(name)
        if tid not in self.entities:
            self.entities[tid] = {"kind": "table", "label": name, "data": {"migration": source}, "evidence": self.evidence(source)}
            self.tables[name] = []
        return tid

    def contains(self, parent, child, source):
        rid = "contains:" + esc(parent) + "/" + esc(child)
        self.relationships[rid] = {"kind": "contains", "from": parent, "to": child, "evidence": self.evidence(source)}

    def constraint(self, table, kind, columns, source, label=None, extra=None):
        cid = "constraint:" + table + "/" + kind + "/" + ",".join(columns)
        data = {"type": kind, "table": table, "columns": list(columns)}
        data.update(extra or {})
        self.entities[cid] = {
            "kind": "constraint",
            "label": label or kind + " (" + ", ".join(columns) + ")",
            "data": data,
            "evidence": self.evidence(source),
        }
        self.contains(self.table_id(table), cid, source)
        for column in columns:
            target = self.column_id(table, column)
            if target in self.entities:
                rid = "constrains:" + esc(cid) + "/" + esc(target)
                self.relationships[rid] = {"kind": "constrains", "from": cid, "to": target, "evidence": self.evidence(source)}
        return cid

    def add_column(self, table, definition, source):
        match = re.match(IDENT + r"\s+(.*)$", definition.strip(), re.S)
        if not match:
            self.ignored.append(source + ": " + normalize(definition))
            return
        name, rest = match.group(1), normalize(match.group(2))
        words = rest.split(" ")
        type_words = []
        for word in words:
            if word.upper() in CONSTRAINT_WORDS:
                break
            type_words.append(word)
        col_type = " ".join(type_words).upper()
        tail = rest[len(" ".join(type_words)):].strip()
        upper = tail.upper()
        primary = "PRIMARY KEY" in upper
        default = re.search(r"DEFAULT\s+(.+?)(?=\s+(?:NOT\s+NULL|NULL|UNIQUE|REFERENCES|PRIMARY|CHECK)\b|$)", tail, re.I)
        data = {
            "type": col_type,
            "databaseType": col_type.lower(),
            "nullable": not primary and "NOT NULL" not in upper,
            "primaryKey": primary,
            "default": default.group(1) if default else None,
            "migration": source,
        }
        cid = self.column_id(table, name)
        self.entities[cid] = {"kind": "column", "label": name, "data": data, "evidence": self.evidence(source)}
        self.tables[table].append(name)
        self.contains(self.table_id(table), cid, source)
        if primary:
            self.constraint(table, "primary-key", [name], source)
        if re.search(r"\bUNIQUE\b", upper):
            self.constraint(table, "unique", [name], source)
        ref = re.search(r"REFERENCES\s+" + IDENT + r"\s*(?:\(\s*" + IDENT + r"\s*\))?", tail, re.I)
        if ref:
            self.foreign_key(table, [name], ref.group(1), [ref.group(2) or "id"], source)

    def foreign_key(self, table, columns, target, principal, source):
        fk = self.constraint(table, "foreign-key", columns, source, extra={"references": target, "principalColumns": principal})
        target_table = self.table_id(target)
        if target_table in self.entities:
            rid = "references:" + esc(fk) + "/" + esc(target_table)
            self.relationships[rid] = {"kind": "references", "from": fk, "to": target_table, "evidence": self.evidence(source)}
        for column, principal_column in zip(columns, principal):
            src, dst = self.column_id(table, column), self.column_id(target, principal_column)
            if src in self.entities and dst in self.entities:
                rid = "foreign-key:" + esc(src) + "/" + esc(dst)
                self.relationships[rid] = {
                    "kind": "foreign-key",
                    "from": src,
                    "to": dst,
                    "data": {"columns": [column], "principalColumns": [principal_column]},
                    "evidence": self.evidence(source),
                }

    def table_constraint(self, table, definition, source):
        text = normalize(definition)
        upper = text.upper()
        cols = lambda s: [c.strip().strip('"') for c in s.split(",")]
        pk = re.match(r"(?:CONSTRAINT\s+\w+\s+)?PRIMARY\s+KEY\s*\((.*?)\)", text, re.I)
        if pk:
            for column in cols(pk.group(1)):
                cid = self.column_id(table, column)
                if cid in self.entities:
                    self.entities[cid]["data"]["primaryKey"] = True
                    self.entities[cid]["data"]["nullable"] = False
            self.constraint(table, "primary-key", cols(pk.group(1)), source)
            return
        unique = re.match(r"(?:CONSTRAINT\s+\w+\s+)?UNIQUE\s*\((.*?)\)", text, re.I)
        if unique:
            self.constraint(table, "unique", cols(unique.group(1)), source)
            return
        fk = re.match(r"(?:CONSTRAINT\s+\w+\s+)?FOREIGN\s+KEY\s*\((.*?)\)\s*REFERENCES\s+" + IDENT + r"\s*\((.*?)\)", text, re.I)
        if fk:
            self.foreign_key(table, cols(fk.group(1)), fk.group(2), cols(fk.group(3)), source)
            return
        if upper.startswith(("CHECK", "CONSTRAINT")):
            self.ignored.append(source + ": " + text)
            return
        self.add_column(table, definition, source)

    def apply(self, statement, source):
        create = CREATE_TABLE.match(statement)
        if create:
            name = create.group(1)
            self.add_table(name, source)
            for part in split_top_level(create.group(2)):
                self.table_constraint(name, part, source)
            return
        alter = ADD_COLUMN.match(statement)
        if alter:
            table = alter.group(1)
            if table not in self.tables:
                raise SystemExit(source + ": ALTER TABLE on unknown table " + table)
            self.add_column(table, alter.group(2), source)
            return
        index = CREATE_INDEX.match(statement)
        if index:
            unique, name, table, method, columns, where = index.groups()
            if table not in self.tables:
                raise SystemExit(source + ": CREATE INDEX on unknown table " + table)
            column_list = [c.strip().strip('"') for c in columns.split(",")]
            kind = "unique" if unique else "index"
            extra = {"name": name, "method": (method or "btree").lower(), "where": normalize(where) if where else None}
            label = name + (" (partial)" if where else "")
            # Keyed by the index's name: Postgres identifies indexes by name.
            cid = "index:" + table + "/" + name
            self.entities[cid] = {
                "kind": "constraint",
                "label": label,
                "data": dict({"type": kind, "table": table, "columns": column_list, "migration": source}, **extra),
                "evidence": self.evidence(source),
            }
            self.contains(self.table_id(table), cid, source)
            for column in column_list:
                target = self.column_id(table, column)
                if target in self.entities:
                    rid = "constrains:" + esc(cid) + "/" + esc(target)
                    self.relationships[rid] = {"kind": "constrains", "from": cid, "to": target, "evidence": self.evidence(source)}
            return
        self.ignored.append(source + ": " + normalize(statement)[:120])


def main():
    files = sorted(path for path in request.files() if MIGRATIONS.match(path))
    if not request.subject_matches("migrations/*.sql") or not files:
        result(schema="database/v0", entities={}, relationships={})
        return
    schema = Schema()
    for path in files:
        with open(request.root + "/" + path, encoding="utf-8") as handle:
            sql = handle.read()
        for statement in statements(sql):
            schema.apply(statement, path)
    result(
        schema="database/v0",
        entities=schema.entities,
        relationships=schema.relationships,
        metadata={
            "authority": "qrunnr migrations under migrations/, replayed in file-name order",
            "migrations": files,
            "ignoredStatements": schema.ignored,
        },
    )


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception as error:  # fail loudly
        print("postgres-schema: " + str(error), file=sys.stderr)
        sys.exit(1)

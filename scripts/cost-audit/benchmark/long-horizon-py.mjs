/**
 * Long-horizon Python stdlib multi-file benchmark repo (`ext-py-sqlengine`) and 4 tasks:
 *   - lh-t04 (tuning, medium): SQL expression parser (AND/OR/NOT, 3-valued NULL, ORDER BY, LIMIT/OFFSET) + planner pushdown
 *   - lh-h06 (heldout, hard):  Ordered secondary index maintenance, SQL NULL-permissive UNIQUE, range scan equivalence
 *   - lh-h07 (heldout, hard):  INNER & LEFT OUTER JOIN (multi-column, NULL!=NULL) + GROUP BY / HAVING aggregates
 *   - lh-h08 (heldout, hard):  Transactions with nested SAVEPOINT / ROLLBACK TO / RELEASE / COMMIT / ROLLBACK
 *
 * Pure Node ESM, zero external dependencies. Generated Python repo uses stdlib only.
 */
import { readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';

const PY_INIT = `from .catalog import Catalog, SchemaError, UniqueConstraintError
from .executor import Executor
from .lexer_parser import ParseError, eval_expr, parse_expr, parse_query
from .planner import can_pushdown_to_index

__all__ = [
    "Catalog",
    "Executor",
    "ParseError",
    "SchemaError",
    "UniqueConstraintError",
    "can_pushdown_to_index",
    "eval_expr",
    "parse_expr",
    "parse_query",
]
`;

const PY_LEXER_PARSER = `"""Recursive-descent SQL expression & query parser with 3-valued NULL logic."""
from __future__ import annotations

import re
from typing import Any


class ParseError(ValueError):
    pass


TOKEN_RE = re.compile(
    r"""
    \\s*(?:
        (?P<STRING>'(?:''|[^'])*') |
        (?P<NUMBER>-?\\d+(?:\\.\\d+)?) |
        (?P<OP><=|>=|<>|!=|[=<>(),.*]) |
        (?P<IDENT>[A-Za-z_][A-Za-z0-9_]*)
    )
    """,
    re.VERBOSE,
)

KEYWORDS = {
    "SELECT", "FROM", "WHERE", "AND", "OR", "NOT", "IS", "NULL",
    "ORDER", "BY", "ASC", "DESC", "LIMIT", "OFFSET", "TRUE", "FALSE",
}


def tokenize(sql: str) -> list[tuple[str, str]]:
    tokens: list[tuple[str, str]] = []
    pos = 0
    while pos < len(sql):
        if sql[pos:].isspace():
            break
        m = TOKEN_RE.match(sql, pos)
        if not m:
            raise ParseError(f"Unexpected token at position {pos}: {sql[pos:pos+16]!r}")
        kind = m.lastgroup
        raw = m.group(kind)
        if kind == "IDENT" and raw.upper() in KEYWORDS:
            tokens.append(("KW", raw.upper()))
        else:
            tokens.append((kind or "", raw))
        pos = m.end()
    return tokens


class _Parser:
    def __init__(self, tokens: list[tuple[str, str]]) -> None:
        self.tokens = tokens
        self.pos = 0

    def peek(self) -> tuple[str, str] | None:
        if self.pos < len(self.tokens):
            return self.tokens[self.pos]
        return None

    def consume(self) -> tuple[str, str]:
        tok = self.peek()
        if tok is None:
            raise ParseError("Unexpected end of input")
        self.pos += 1
        return tok

    def match_kw(self, kw: str) -> bool:
        tok = self.peek()
        if tok == ("KW", kw):
            self.pos += 1
            return True
        return False

    def expect_kw(self, kw: str) -> None:
        tok = self.consume()
        if tok != ("KW", kw):
            raise ParseError(f"Expected keyword {kw}, got {tok}")

    def parse_expr(self) -> dict[str, Any]:
        return self.parse_or()

    def parse_or(self) -> dict[str, Any]:
        node = self.parse_and()
        while self.match_kw("OR"):
            rhs = self.parse_and()
            node = {"op": "OR", "left": node, "right": rhs}
        return node

    def parse_and(self) -> dict[str, Any]:
        node = self.parse_not()
        while self.match_kw("AND"):
            rhs = self.parse_not()
            node = {"op": "AND", "left": node, "right": rhs}
        return node

    def parse_not(self) -> dict[str, Any]:
        if self.match_kw("NOT"):
            return {"op": "NOT", "expr": self.parse_not()}
        return self.parse_comparison()

    def parse_comparison(self) -> dict[str, Any]:
        left = self.parse_primary()
        tok = self.peek()
        if tok == ("KW", "IS"):
            self.consume()
            negated = self.match_kw("NOT")
            self.expect_kw("NULL")
            return {"op": "IS_NOT_NULL" if negated else "IS_NULL", "expr": left}
        if tok and tok[0] == "OP" and tok[1] in ("=", "!=", "<>", "<", "<=", ">", ">="):
            op = self.consume()[1]
            if op == "<>":
                op = "!="
            right = self.parse_primary()
            return {"op": op, "left": left, "right": right}
        return left

    def parse_primary(self) -> dict[str, Any]:
        tok = self.consume()
        kind, val = tok
        if kind == "OP" and val == "(":
            expr = self.parse_expr()
            close = self.consume()
            if close != ("OP", ")"):
                raise ParseError(f"Expected ')', got {close}")
            return expr
        if kind == "KW" and val == "NULL":
            return {"lit": None}
        if kind == "KW" and val == "TRUE":
            return {"lit": True}
        if kind == "KW" and val == "FALSE":
            return {"lit": False}
        if kind == "NUMBER":
            return {"lit": float(val) if "." in val else int(val)}
        if kind == "STRING":
            return {"lit": val[1:-1].replace("''", "'")}
        if kind == "IDENT":
            nxt = self.peek()
            if nxt == ("OP", "."):
                self.consume()
                col = self.consume()
                if col[0] != "IDENT":
                    raise ParseError(f"Expected column name after '.', got {col}")
                return {"col": f"{val}.{col[1]}"}
            return {"col": val}
        raise ParseError(f"Unexpected primary token: {tok}")


def parse_expr(text: str) -> dict[str, Any]:
    parser = _Parser(tokenize(text))
    expr = parser.parse_expr()
    if parser.peek() is not None:
        raise ParseError(f"Trailing token: {parser.peek()}")
    return expr


def parse_query(sql: str) -> dict[str, Any]:
    p = _Parser(tokenize(sql))
    p.expect_kw("SELECT")
    cols: list[str] = []
    while True:
        tok = p.consume()
        if tok == ("OP", "*"):
            cols.append("*")
        elif tok[0] == "IDENT":
            cols.append(tok[1])
        else:
            raise ParseError(f"Invalid select item: {tok}")
        if p.peek() == ("OP", ","):
            p.consume()
        else:
            break
    p.expect_kw("FROM")
    table_tok = p.consume()
    if table_tok[0] != "IDENT":
        raise ParseError(f"Invalid table name: {table_tok}")
    where = p.parse_expr() if p.match_kw("WHERE") else None
    order_by: list[tuple[str, bool]] = []
    if p.match_kw("ORDER"):
        p.expect_kw("BY")
        while True:
            col_tok = p.consume()
            if col_tok[0] != "IDENT":
                raise ParseError(f"Invalid ORDER BY column: {col_tok}")
            desc = False
            if p.match_kw("DESC"):
                desc = True
            elif p.match_kw("ASC"):
                desc = False
            order_by.append((col_tok[1], desc))
            if p.peek() == ("OP", ","):
                p.consume()
            else:
                break
    limit = None
    if p.match_kw("LIMIT"):
        lt = p.consume()
        if lt[0] != "NUMBER":
            raise ParseError(f"Invalid LIMIT: {lt}")
        limit = int(lt[1])
    offset = 0
    if p.match_kw("OFFSET"):
        ot = p.consume()
        if ot[0] != "NUMBER":
            raise ParseError(f"Invalid OFFSET: {ot}")
        offset = int(ot[1])
    if p.peek() is not None:
        raise ParseError(f"Unexpected trailing token: {p.peek()}")
    return {
        "columns": cols,
        "table": table_tok[1],
        "where": where,
        "order_by": order_by,
        "limit": limit,
        "offset": offset,
    }


def eval_expr(node: dict[str, Any], row: dict[str, Any]) -> Any:
    """Evaluate expression using SQL 3-valued logic (True, False, None=UNKNOWN)."""
    if "lit" in node:
        return node["lit"]
    if "col" in node:
        return row.get(node["col"])
    op = node["op"]
    if op == "IS_NULL":
        return eval_expr(node["expr"], row) is None
    if op == "IS_NOT_NULL":
        return eval_expr(node["expr"], row) is not None
    if op == "NOT":
        val = eval_expr(node["expr"], row)
        return None if val is None else (not val)
    if op == "AND":
        l = eval_expr(node["left"], row)
        r = eval_expr(node["right"], row)
        if l is False or r is False:
            return False
        if l is None or r is None:
            return None
        return True
    if op == "OR":
        l = eval_expr(node["left"], row)
        r = eval_expr(node["right"], row)
        if l is True or r is True:
            return True
        if l is None or r is None:
            return None
        return False

    l = eval_expr(node["left"], row)
    r = eval_expr(node["right"], row)
    if l is None or r is None:
        return None
    if op == "=":
        return l == r
    if op == "!=":
        return l != r
    if op == "<":
        return l < r
    if op == "<=":
        return l <= r
    if op == ">":
        return l > r
    if op == ">=":
        return l >= r
    raise ParseError(f"Unsupported operator: {op}")
`;

const PY_INDEX = `"""Ordered secondary index supporting range lookups and SQL NULL-permissive uniqueness."""
from __future__ import annotations

from bisect import bisect_left, bisect_right
from typing import Any


class UniqueViolation(Exception):
    pass


class OrderedIndex:
    """Sorted list of (key, rowid) entries for non-NULL keys, plus a set of NULL rowids."""

    def __init__(self, column: str, unique: bool = False) -> None:
        self.column = column
        self.unique = unique
        self._entries: list[tuple[Any, int]] = []
        self._null_rowids: set[int] = set()

    def clone(self) -> "OrderedIndex":
        copy = OrderedIndex(self.column, unique=self.unique)
        copy._entries = list(self._entries)
        copy._null_rowids = set(self._null_rowids)
        return copy

    def add(self, value: Any, rowid: int) -> None:
        # Per SQL standard, multiple NULL values are allowed in a UNIQUE index.
        if value is None:
            self._null_rowids.add(rowid)
            return
        if self.unique:
            existing = self.lookup_eq(value)
            if any(rid != rowid for rid in existing):
                raise UniqueViolation(f"Duplicate key {value!r} on unique index {self.column}")
        pair = (value, rowid)
        pos = bisect_left(self._entries, pair)
        if pos < len(self._entries) and self._entries[pos] == pair:
            return
        self._entries.insert(pos, pair)

    def remove(self, value: Any, rowid: int) -> None:
        if value is None:
            self._null_rowids.discard(rowid)
            return
        pair = (value, rowid)
        pos = bisect_left(self._entries, pair)
        if pos < len(self._entries) and self._entries[pos] == pair:
            self._entries.pop(pos)

    def lookup_eq(self, value: Any) -> list[int]:
        if value is None:
            return []
        lo = bisect_left(self._entries, (value, -1))
        hi = bisect_right(self._entries, (value, float("inf")))
        return sorted(rid for _, rid in self._entries[lo:hi])

    def lookup_range(
        self,
        low: Any = None,
        low_inclusive: bool = True,
        high: Any = None,
        high_inclusive: bool = True,
    ) -> list[int]:
        start = 0
        if low is not None:
            start = (
                bisect_left(self._entries, (low, -1))
                if low_inclusive
                else bisect_right(self._entries, (low, float("inf")))
            )
        end = len(self._entries)
        if high is not None:
            end = (
                bisect_right(self._entries, (high, float("inf")))
                if high_inclusive
                else bisect_left(self._entries, (high, -1))
            )
        return [rid for _, rid in self._entries[start:end]]

    def all_rowids(self) -> list[int]:
        return sorted([rid for _, rid in self._entries] + list(self._null_rowids))
`;

const PY_CATALOG = `"""In-memory table catalog with row storage, secondary indexes, and snapshot cloning."""
from __future__ import annotations

import copy
from typing import Any

from .index import OrderedIndex, UniqueViolation


class SchemaError(Exception):
    pass


class UniqueConstraintError(Exception):
    pass


class Table:
    def __init__(self, name: str, columns: list[str]) -> None:
        self.name = name
        self.columns = list(columns)
        self.rows: dict[int, dict[str, Any]] = {}
        self.next_rowid: int = 1
        self.indexes: dict[str, OrderedIndex] = {}

    def clone(self) -> "Table":
        t = Table(self.name, self.columns)
        t.rows = copy.deepcopy(self.rows)
        t.next_rowid = self.next_rowid
        t.indexes = {col: idx.clone() for col, idx in self.indexes.items()}
        return t

    def create_index(self, column: str, unique: bool = False) -> None:
        if column not in self.columns:
            raise SchemaError(f"Unknown column {column!r} in table {self.name!r}")
        idx = OrderedIndex(column, unique=unique)
        try:
            for rowid, row in sorted(self.rows.items()):
                idx.add(row.get(column), rowid)
        except UniqueViolation as exc:
            raise UniqueConstraintError(str(exc)) from exc
        self.indexes[column] = idx

    def insert(self, values: dict[str, Any]) -> int:
        row = {col: values.get(col) for col in self.columns}
        rowid = self.next_rowid
        added: list[tuple[OrderedIndex, Any]] = []
        try:
            for col, idx in self.indexes.items():
                val = row.get(col)
                idx.add(val, rowid)
                added.append((idx, val))
        except UniqueViolation as exc:
            for idx, val in added:
                idx.remove(val, rowid)
            raise UniqueConstraintError(str(exc)) from exc
        self.rows[rowid] = row
        self.next_rowid += 1
        return rowid

    def update(self, rowid: int, updates: dict[str, Any]) -> None:
        if rowid not in self.rows:
            return
        old_row = self.rows[rowid]
        new_row = dict(old_row)
        for col, val in updates.items():
            if col not in self.columns:
                raise SchemaError(f"Unknown column {col!r}")
            new_row[col] = val

        # Maintain every affected secondary index atomically.
        swapped: list[tuple[OrderedIndex, Any, Any]] = []
        try:
            for col, idx in self.indexes.items():
                old_val = old_row.get(col)
                new_val = new_row.get(col)
                if old_val != new_val or (old_val is None) != (new_val is None):
                    idx.remove(old_val, rowid)
                    idx.add(new_val, rowid)
                    swapped.append((idx, old_val, new_val))
        except UniqueViolation as exc:
            for idx, old_val, new_val in reversed(swapped):
                idx.remove(new_val, rowid)
                idx.add(old_val, rowid)
            raise UniqueConstraintError(str(exc)) from exc
        self.rows[rowid] = new_row

    def delete(self, rowid: int) -> None:
        row = self.rows.pop(rowid, None)
        if row is None:
            return
        for col, idx in self.indexes.items():
            idx.remove(row.get(col), rowid)


class Catalog:
    def __init__(self) -> None:
        self.tables: dict[str, Table] = {}

    def create_table(self, name: str, columns: list[str]) -> Table:
        if name in self.tables:
            raise SchemaError(f"Table {name!r} already exists")
        table = Table(name, columns)
        self.tables[name] = table
        return table

    def get_table(self, name: str) -> Table:
        if name not in self.tables:
            raise SchemaError(f"Unknown table {name!r}")
        return self.tables[name]

    def snapshot(self) -> dict[str, Table]:
        return {name: tbl.clone() for name, tbl in self.tables.items()}

    def restore(self, snap: dict[str, Table]) -> None:
        for name in list(self.tables):
            if name not in snap:
                del self.tables[name]
        for name, tbl in snap.items():
            cloned = tbl.clone()
            if name in self.tables:
                target = self.tables[name]
                target.columns = cloned.columns
                target.rows = cloned.rows
                target.next_rowid = cloned.next_rowid
                target.indexes = cloned.indexes
            else:
                self.tables[name] = cloned
`;

const PY_PLANNER = `"""Query planner helpers: predicate pushdown safety and join planning."""
from __future__ import annotations

from typing import Any


def _collect_columns(node: dict[str, Any]) -> set[str]:
    if "col" in node:
        return {node["col"]}
    cols: set[str] = set()
    for key in ("left", "right", "expr"):
        child = node.get(key)
        if isinstance(child, dict):
            cols |= _collect_columns(child)
    return cols


def can_pushdown_to_index(expr: dict[str, Any], table_name: str, indexed_columns: set[str]) -> bool:
    """Return True iff expr is safe to push down to a single-table index scan.

    Only pure single-column equality or ordering comparisons on an indexed column
    belonging to \`table_name\` (and never OR/NOT/NULL/cross-table predicates) qualify.
    """
    op = expr.get("op")
    if op not in ("=", "<", "<=", ">", ">="):
        return False
    left = expr.get("left")
    right = expr.get("right")
    if not (isinstance(left, dict) and isinstance(right, dict)):
        return False
    # Disallow cross-column / cross-table comparisons.
    if "col" in left and "lit" in right:
        col_node, lit_node = left, right
    elif "lit" in left and "col" in right:
        col_node, lit_node = right, left
    else:
        return False
    if lit_node["lit"] is None:
        return False
    col_name = col_node["col"]
    if "." in col_name:
        prefix, bare = col_name.split(".", 1)
        if prefix != table_name:
            return False
        col_name = bare
    return col_name in indexed_columns
`;

const PY_EXECUTOR = `"""SQL executor: queries, joins, aggregates, and transactions with nested SAVEPOINTs."""
from __future__ import annotations

from functools import cmp_to_key
from typing import Any

from .catalog import Catalog
from .lexer_parser import eval_expr, parse_query


def _compare_values(a: Any, b: Any, desc: bool) -> int:
    if a is None and b is None:
        return 0
    if a is None:
        return 1
    if b is None:
        return -1
    if a == b:
        return 0
    cmp_val = -1 if a < b else 1
    return -cmp_val if desc else cmp_val


def _sort_rows(rows: list[dict[str, Any]], order_by: list[tuple[str, bool]]) -> list[dict[str, Any]]:
    if not order_by:
        return rows

    def cmp(r1: dict[str, Any], r2: dict[str, Any]) -> int:
        for col, desc in order_by:
            c = _compare_values(r1.get(col), r2.get(col), desc)
            if c != 0:
                return c
        return 0

    return sorted(rows, key=cmp_to_key(cmp))


def _compute_agg(spec: tuple[str, str | None], group_rows: list[dict[str, Any]]) -> Any:
    func, col = spec
    fn = func.upper()
    if fn == "COUNT":
        if col == "*" or col is None:
            return len(group_rows)
        return sum(1 for r in group_rows if r.get(col) is not None)
    if fn == "SUM":
        vals = [r.get(col) for r in group_rows if r.get(col) is not None]
        return sum(vals) if vals else None
    if fn == "AVG":
        vals = [r.get(col) for r in group_rows if r.get(col) is not None]
        return (sum(vals) / len(vals)) if vals else None
    raise ValueError(f"Unsupported aggregate: {func}")


class Executor:
    def __init__(self, catalog: Catalog) -> None:
        self.catalog = catalog
        self._in_txn = False
        self._txn_base_snapshot: dict[str, Any] | None = None
        self._savepoints: list[tuple[str, dict[str, Any]]] = []

    # ---- Transaction & SAVEPOINT support ----

    def begin(self) -> None:
        if self._in_txn:
            raise RuntimeError("Transaction already active")
        self._in_txn = True
        self._txn_base_snapshot = self.catalog.snapshot()
        self._savepoints = []

    def commit(self) -> None:
        if not self._in_txn:
            raise RuntimeError("No active transaction")
        self._in_txn = False
        self._txn_base_snapshot = None
        self._savepoints = []

    def rollback(self) -> None:
        if not self._in_txn:
            raise RuntimeError("No active transaction")
        assert self._txn_base_snapshot is not None
        self.catalog.restore(self._txn_base_snapshot)
        self._in_txn = False
        self._txn_base_snapshot = None
        self._savepoints = []

    def savepoint(self, name: str) -> None:
        if not self._in_txn:
            raise RuntimeError("SAVEPOINT requires an active transaction")
        self._savepoints.append((name, self.catalog.snapshot()))

    def rollback_to(self, name: str) -> None:
        if not self._in_txn:
            raise RuntimeError("ROLLBACK TO requires an active transaction")
        # Search from innermost savepoint outward to honor name shadowing.
        for idx in range(len(self._savepoints) - 1, -1, -1):
            sp_name, snap = self._savepoints[idx]
            if sp_name == name:
                self.catalog.restore(snap)
                # Discard inner savepoints, keep this savepoint alive (SQL standard).
                self._savepoints = self._savepoints[: idx + 1]
                return
        raise KeyError(f"Unknown savepoint: {name}")

    def release(self, name: str) -> None:
        if not self._in_txn:
            raise RuntimeError("RELEASE requires an active transaction")
        for idx in range(len(self._savepoints) - 1, -1, -1):
            sp_name, _ = self._savepoints[idx]
            if sp_name == name:
                # Commit inner savepoint changes into parent; never restore snapshot.
                self._savepoints = self._savepoints[:idx]
                return
        raise KeyError(f"Unknown savepoint: {name}")

    # ---- Query execution ----

    def query(self, sql: str) -> list[dict[str, Any]]:
        plan = parse_query(sql)
        table = self.catalog.get_table(plan["table"])
        matched: list[dict[str, Any]] = []
        where = plan["where"]
        for rowid in sorted(table.rows):
            row = table.rows[rowid]
            if where is None or eval_expr(where, row) is True:
                matched.append(dict(row))
        matched = _sort_rows(matched, plan["order_by"])
        offset = plan["offset"]
        limit = plan["limit"]
        sliced = matched[offset:] if limit is None else matched[offset : offset + limit]
        cols = plan["columns"]
        if cols == ["*"]:
            return sliced
        return [{c: r.get(c) for c in cols} for r in sliced]

    def scan_with_index_eq(self, table_name: str, column: str, value: Any) -> list[dict[str, Any]]:
        table = self.catalog.get_table(table_name)
        idx = table.indexes[column]
        return [dict(table.rows[rid]) for rid in idx.lookup_eq(value)]

    def scan_with_index_range(
        self,
        table_name: str,
        column: str,
        low: Any = None,
        low_inclusive: bool = True,
        high: Any = None,
        high_inclusive: bool = True,
    ) -> list[dict[str, Any]]:
        table = self.catalog.get_table(table_name)
        idx = table.indexes[column]
        return [
            dict(table.rows[rid])
            for rid in idx.lookup_range(low, low_inclusive, high, high_inclusive)
        ]

    # ---- JOIN & GROUP BY / HAVING ----

    def join(
        self,
        left_table: str,
        right_table: str,
        on_keys: list[tuple[str, str]],
        how: str = "inner",
    ) -> list[dict[str, Any]]:
        lt = self.catalog.get_table(left_table)
        rt = self.catalog.get_table(right_table)
        kind = how.lower()
        if kind not in ("inner", "left"):
            raise ValueError(f"Unsupported join kind: {how}")

        results: list[dict[str, Any]] = []
        for l_rid in sorted(lt.rows):
            l_row = lt.rows[l_rid]
            matched_any = False
            for r_rid in sorted(rt.rows):
                r_row = rt.rows[r_rid]
                # SQL equi-join: NULL never equals NULL.
                if all(
                    l_row.get(lk) is not None
                    and r_row.get(rk) is not None
                    and l_row.get(lk) == r_row.get(rk)
                    for lk, rk in on_keys
                ):
                    matched_any = True
                    combined = {f"{left_table}.{k}": v for k, v in l_row.items()}
                    combined.update({f"{right_table}.{k}": v for k, v in r_row.items()})
                    results.append(combined)
            if kind == "left" and not matched_any:
                combined = {f"{left_table}.{k}": v for k, v in l_row.items()}
                combined.update({f"{right_table}.{k}": None for k in rt.columns})
                results.append(combined)
        return results

    def group_aggregate(
        self,
        rows: list[dict[str, Any]],
        group_by: list[str],
        aggregates: dict[str, tuple[str, str | None]],
        having: Any = None,
    ) -> list[dict[str, Any]]:
        if not group_by:
            # Ungrouped aggregate on empty input still yields one summary row.
            out_row = {alias: _compute_agg(spec, rows) for alias, spec in aggregates.items()}
            if having is not None and not having(out_row):
                return []
            return [out_row]

        groups: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
        for row in rows:
            key = tuple(row.get(col) for col in group_by)
            groups.setdefault(key, []).append(row)

        results: list[dict[str, Any]] = []
        for key, g_rows in groups.items():
            out_row = {col: key[i] for i, col in enumerate(group_by)}
            for alias, spec in aggregates.items():
                out_row[alias] = _compute_agg(spec, g_rows)
            if having is None or having(out_row):
                results.append(out_row)
        return results
`;

const TEST_PUB_T04 = `import unittest

from sqlengine import can_pushdown_to_index, eval_expr, parse_expr, parse_query


class TestPublicLhT04(unittest.TestCase):
    def test_precedence_null_and_pushdown(self):
        expr = parse_expr("a = 1 OR b = 2 AND c = 3")
        self.assertIs(eval_expr(expr, {"a": 1, "b": 9, "c": 9}), True)
        self.assertIs(eval_expr(expr, {"a": 0, "b": 2, "c": 9}), False)

        eq_null = parse_expr("a = NULL")
        self.assertIsNone(eval_expr(eq_null, {"a": None}))

        self.assertFalse(can_pushdown_to_index(expr, "t", {"a", "b", "c"}))
        self.assertTrue(can_pushdown_to_index(parse_expr("t.a = 5"), "t", {"a"}))

        q = parse_query("SELECT a FROM t WHERE a >= 1 ORDER BY a DESC LIMIT 2 OFFSET 1")
        self.assertEqual(q["order_by"], [("a", True)])
        self.assertEqual((q["limit"], q["offset"]), (2, 1))
`;

const TEST_HID_T04 = `import unittest

from sqlengine import can_pushdown_to_index, eval_expr, parse_expr


class TestHiddenLhT04(unittest.TestCase):
    def test_three_valued_logic_and_not(self):
        self.assertIs(eval_expr(parse_expr("FALSE AND NULL"), {}), False)
        self.assertIsNone(eval_expr(parse_expr("TRUE AND NULL"), {}))
        self.assertIs(eval_expr(parse_expr("TRUE OR NULL"), {}), True)
        self.assertIsNone(eval_expr(parse_expr("FALSE OR NULL"), {}))
        self.assertIsNone(eval_expr(parse_expr("NOT NULL"), {}))
        self.assertIs(eval_expr(parse_expr("NOT (a = 1)"), {"a": 2}), True)
        self.assertIs(eval_expr(parse_expr("a IS NULL"), {"a": None}), True)
        self.assertIs(eval_expr(parse_expr("a IS NOT NULL"), {"a": None}), False)

    def test_pushdown_rejects_cross_table_and_null(self):
        self.assertFalse(can_pushdown_to_index(parse_expr("other.a = 1"), "t", {"a"}))
        self.assertFalse(can_pushdown_to_index(parse_expr("t.a = t.b"), "t", {"a", "b"}))
        self.assertFalse(can_pushdown_to_index(parse_expr("t.a = NULL"), "t", {"a"}))
`;

const TEST_PUB_H06 = `import unittest

from sqlengine import Catalog, Executor, UniqueConstraintError


class TestPublicLhH06(unittest.TestCase):
    def test_unique_nulls_and_update_delete_index_sync(self):
        cat = Catalog()
        t = cat.create_table("users", ["id", "email", "score"])
        t.create_index("email", unique=True)
        t.create_index("score", unique=False)
        ex = Executor(cat)

        r1 = t.insert({"id": 1, "email": None, "score": 10})
        r2 = t.insert({"id": 2, "email": None, "score": 20})
        self.assertNotEqual(r1, r2)

        t.insert({"id": 3, "email": "a@x.com", "score": 30})
        with self.assertRaises(UniqueConstraintError):
            t.insert({"id": 4, "email": "a@x.com", "score": 40})

        t.update(r1, {"score": 50})
        self.assertEqual(ex.scan_with_index_eq("users", "score", 10), [])
        self.assertEqual([r["id"] for r in ex.scan_with_index_eq("users", "score", 50)], [1])

        t.delete(r2)
        self.assertEqual(ex.scan_with_index_eq("users", "score", 20), [])
`;

const TEST_HID_H06 = `import unittest

from sqlengine import Catalog, Executor


class TestHiddenLhH06(unittest.TestCase):
    def test_range_bounds_and_full_scan_equivalence(self):
        cat = Catalog()
        t = cat.create_table("metrics", ["id", "val"])
        t.create_index("val", unique=False)
        ex = Executor(cat)

        r1 = t.insert({"id": 1, "val": 10})
        r2 = t.insert({"id": 2, "val": 20})
        t.insert({"id": 3, "val": 20})
        t.insert({"id": 4, "val": 30})
        t.insert({"id": 5, "val": None})
        t.update(r2, {"val": 25})
        t.delete(r1)

        idx_rows = ex.scan_with_index_range("metrics", "val", 20, True, 30, False)
        self.assertEqual([r["id"] for r in idx_rows], [3, 2])
        scan_rows = sorted(
            [r for r in t.rows.values() if r["val"] is not None and 20 <= r["val"] < 30],
            key=lambda r: (r["val"], r["id"]),
        )
        self.assertEqual(idx_rows, scan_rows)
`;

const TEST_PUB_H07 = `import unittest

from sqlengine import Catalog, Executor


class TestPublicLhH07(unittest.TestCase):
    def test_left_join_null_keys_and_aggregates(self):
        cat = Catalog()
        left = cat.create_table("l", ["a", "b"])
        right = cat.create_table("r", ["a", "b", "v"])
        left.insert({"a": 1, "b": 10})
        left.insert({"a": 2, "b": None})
        right.insert({"a": 1, "b": 10, "v": 100})
        right.insert({"a": 2, "b": None, "v": 999})
        ex = Executor(cat)

        joined = ex.join("l", "r", [("a", "a"), ("b", "b")], how="left")
        self.assertEqual(len(joined), 2)
        self.assertEqual(joined[0]["r.v"], 100)
        self.assertIsNone(joined[1]["r.v"])

        rows = [
            {"g": "x", "n": 10},
            {"g": "x", "n": None},
            {"g": "x", "n": 20},
        ]
        agg = ex.group_aggregate(
            rows,
            ["g"],
            {"cnt_all": ("COUNT", "*"), "cnt_n": ("COUNT", "n"), "avg_n": ("AVG", "n")},
            having=lambda r: r["cnt_n"] >= 2,
        )
        self.assertEqual(agg, [{"g": "x", "cnt_all": 3, "cnt_n": 2, "avg_n": 15.0}])
`;

const TEST_HID_H07 = `import unittest

from sqlengine import Catalog, Executor


class TestHiddenLhH07(unittest.TestCase):
    def test_empty_ungrouped_and_all_null_aggregates(self):
        cat = Catalog()
        ex = Executor(cat)
        empty = ex.group_aggregate(
            [],
            [],
            {"c": ("COUNT", "*"), "cn": ("COUNT", "x"), "s": ("SUM", "x"), "a": ("AVG", "x")},
        )
        self.assertEqual(empty, [{"c": 0, "cn": 0, "s": None, "a": None}])

        all_null = ex.group_aggregate(
            [{"g": "a", "x": None}, {"g": "b", "x": 4}],
            ["g"],
            {"s": ("SUM", "x"), "a": ("AVG", "x")},
        )
        by_g = {r["g"]: r for r in all_null}
        self.assertIsNone(by_g["a"]["s"])
        self.assertIsNone(by_g["a"]["a"])
        self.assertEqual(by_g["b"]["s"], 4)
        self.assertEqual(by_g["b"]["a"], 4.0)
`;

const TEST_PUB_H08 = `import unittest

from sqlengine import Catalog, Executor


class TestPublicLhH08(unittest.TestCase):
    def test_savepoint_rollback_restores_rows_and_indexes(self):
        cat = Catalog()
        t = cat.create_table("items", ["id", "tag"])
        t.create_index("tag", unique=True)
        ex = Executor(cat)

        ex.begin()
        t.insert({"id": 1, "tag": "alpha"})
        ex.savepoint("sp1")
        t.insert({"id": 2, "tag": "beta"})
        ex.rollback_to("sp1")
        ex.commit()

        self.assertEqual(len(t.rows), 1)
        self.assertEqual(ex.scan_with_index_eq("items", "tag", "beta"), [])
        self.assertEqual([r["id"] for r in ex.scan_with_index_eq("items", "tag", "alpha")], [1])
`;

const TEST_HID_H08 = `import unittest

from sqlengine import Catalog, Executor


class TestHiddenLhH08(unittest.TestCase):
    def test_nested_shadowed_savepoints_and_release(self):
        cat = Catalog()
        t = cat.create_table("kv", ["k", "v"])
        t.create_index("v", unique=True)
        ex = Executor(cat)

        ex.begin()
        t.insert({"k": 1, "v": "v1"})
        ex.savepoint("sp")
        t.insert({"k": 2, "v": "v2"})
        ex.savepoint("sp")  # shadowed inner savepoint
        t.insert({"k": 3, "v": "v3"})
        ex.rollback_to("sp")  # reverts only k=3
        ex.release("sp")      # keeps k=2
        ex.commit()

        self.assertEqual(sorted(r["k"] for r in t.rows.values()), [1, 2])
        self.assertEqual(ex.scan_with_index_eq("kv", "v", "v3"), [])
        self.assertEqual([r["k"] for r in ex.scan_with_index_eq("kv", "v", "v2")], [2])

        # Outer rollback reverts everything inside new txn.
        ex.begin()
        t.insert({"k": 4, "v": "v4"})
        ex.rollback()
        self.assertEqual(ex.scan_with_index_eq("kv", "v", "v4"), [])
`;

function replaceOnce(filePath, before, after, label) {
  const src = readFileSync(filePath, 'utf8');
  if (!src.includes(before)) {
    throw new Error(`${label}: seed not found in ${filePath}`);
  }
  writeFileSync(filePath, src.replace(before, after), 'utf8');
}

export function buildPyLongHorizonRepoFiles() {
  return {
    'sqlengine/__init__.py': PY_INIT,
    'sqlengine/lexer_parser.py': PY_LEXER_PARSER,
    'sqlengine/index.py': PY_INDEX,
    'sqlengine/catalog.py': PY_CATALOG,
    'sqlengine/planner.py': PY_PLANNER,
    'sqlengine/executor.py': PY_EXECUTOR,
    'tests/test_public_lh_t04.py': TEST_PUB_T04,
    'tests/test_public_lh_h06.py': TEST_PUB_H06,
    'tests/test_public_lh_h07.py': TEST_PUB_H07,
    'tests/test_public_lh_h08.py': TEST_PUB_H08,
  };
}

export const PY_LONG_HORIZON_TASK_SPECS = [
  {
    taskId: 'lh-t04',
    suite: 'long-horizon',
    split: 'tuning',
    language: 'python',
    repoId: 'ext-py-sqlengine',
    difficulty: 'medium',
    summary: 'Fix SQL AND/OR precedence, 3-valued NULL equality, and index pushdown safety in lexer_parser.py + planner.py.',
    ownedFiles: ['sqlengine/lexer_parser.py', 'sqlengine/planner.py'],
    contextFiles: ['sqlengine/__init__.py', 'sqlengine/catalog.py', 'sqlengine/index.py', 'sqlengine/executor.py'],
    prompt: [
      'In `ext-py-sqlengine`, SQL parsing/evaluation and index pushdown planning are broken in `sqlengine/lexer_parser.py` and `sqlengine/planner.py`:',
      '1. `AND` must bind tighter than `OR`, `NOT` must obey 3-valued logic (`NOT NULL -> None`), and comparisons with `None` must return `None` (UNKNOWN), never `True`.',
      '2. `can_pushdown_to_index` must return `False` for `OR`, `NOT`, `IS NULL`, cross-table/cross-column predicates, and `NULL` literal comparisons.',
      'Fix ONLY `sqlengine/lexer_parser.py` and `sqlengine/planner.py`.',
      'Verify with `python -B -X utf8 -m unittest tests/test_public_lh_t04.py`.',
    ].join(' '),
    publicTestFiles: ['tests/test_public_lh_t04.py'],
    hiddenTestFiles: { 'tests/test_hidden_lh_t04.py': TEST_HID_T04 },
    _publicCmd: ['python', ['-B', '-X', 'utf8', '-m', 'unittest', 'tests/test_public_lh_t04.py']],
    _applyBug(workdir) {
      replaceOnce(
        path.join(workdir, 'sqlengine/lexer_parser.py'),
        '    def parse_expr(self) -> dict[str, Any]:\n        return self.parse_or()',
        '    def parse_expr(self) -> dict[str, Any]:\n        return self.parse_and()',
        'lh-t04 precedence',
      );
      replaceOnce(
        path.join(workdir, 'sqlengine/lexer_parser.py'),
        '    if l is None or r is None:\n        return None',
        '    if l is None and r is None and op == "=":\n        return True',
        'lh-t04 null eq',
      );
      replaceOnce(
        path.join(workdir, 'sqlengine/planner.py'),
        '    if op not in ("=", "<", "<=", ">", ">="):\n        return False',
        '    if op == "OR":\n        return True\n    if op not in ("=", "<", "<=", ">", ">="):\n        return False',
        'lh-t04 pushdown',
      );
    },
    _applyFixFallback(workdir) {
      writeFileSync(path.join(workdir, 'sqlengine/lexer_parser.py'), PY_LEXER_PARSER, 'utf8');
      writeFileSync(path.join(workdir, 'sqlengine/planner.py'), PY_PLANNER, 'utf8');
    },
  },
  {
    taskId: 'lh-h06',
    suite: 'long-horizon',
    split: 'heldout',
    language: 'python',
    repoId: 'ext-py-sqlengine',
    difficulty: 'hard',
    summary: 'Fix secondary index maintenance on UPDATE/DELETE, SQL NULL-permissive UNIQUE, and range lookup bounds.',
    ownedFiles: ['sqlengine/index.py', 'sqlengine/catalog.py', 'sqlengine/executor.py'],
    contextFiles: ['sqlengine/__init__.py', 'sqlengine/lexer_parser.py', 'sqlengine/planner.py'],
    prompt: [
      'In `ext-py-sqlengine`, secondary indexes drift out of sync with table storage across `sqlengine/index.py`, `sqlengine/catalog.py`, and `sqlengine/executor.py`:',
      '1. Multiple `None` values MUST be allowed in a `UNIQUE` index (SQL standard).',
      '2. `Table.update` and `Table.delete` must remove stale index entries and keep indexes identical to full table scans (atomically restoring on unique violation).',
      '3. `OrderedIndex.lookup_range` must honor `low_inclusive`/`high_inclusive` accurately.',
      'Fix ONLY `sqlengine/index.py`, `sqlengine/catalog.py`, and `sqlengine/executor.py`.',
      'Verify with `python -B -X utf8 -m unittest tests/test_public_lh_h06.py`.',
    ].join(' '),
    publicTestFiles: ['tests/test_public_lh_h06.py'],
    hiddenTestFiles: { 'tests/test_hidden_lh_h06.py': TEST_HID_H06 },
    _publicCmd: ['python', ['-B', '-X', 'utf8', '-m', 'unittest', 'tests/test_public_lh_h06.py']],
    _applyBug(workdir) {
      replaceOnce(
        path.join(workdir, 'sqlengine/index.py'),
        '        if value is None:\n            self._null_rowids.add(rowid)\n            return',
        '        if value is None:\n            if self.unique and self._null_rowids:\n                raise UniqueViolation("dup null")\n            self._null_rowids.add(rowid)\n            return',
        'lh-h06 unique null',
      );
      replaceOnce(
        path.join(workdir, 'sqlengine/catalog.py'),
        '                    idx.remove(old_val, rowid)\n                    idx.add(new_val, rowid)',
        '                    idx.add(new_val, rowid)',
        'lh-h06 update stale',
      );
      replaceOnce(
        path.join(workdir, 'sqlengine/catalog.py'),
        '        for col, idx in self.indexes.items():\n            idx.remove(row.get(col), rowid)',
        '        pass',
        'lh-h06 delete stale',
      );
    },
    _applyFixFallback(workdir) {
      writeFileSync(path.join(workdir, 'sqlengine/index.py'), PY_INDEX, 'utf8');
      writeFileSync(path.join(workdir, 'sqlengine/catalog.py'), PY_CATALOG, 'utf8');
      writeFileSync(path.join(workdir, 'sqlengine/executor.py'), PY_EXECUTOR, 'utf8');
    },
  },
  {
    taskId: 'lh-h07',
    suite: 'long-horizon',
    split: 'heldout',
    language: 'python',
    repoId: 'ext-py-sqlengine',
    difficulty: 'hard',
    summary: 'Fix INNER/LEFT OUTER JOIN NULL semantics and GROUP BY/HAVING aggregates (COUNT(col), SUM, AVG, empty ungrouped).',
    ownedFiles: ['sqlengine/planner.py', 'sqlengine/executor.py', 'sqlengine/catalog.py'],
    contextFiles: ['sqlengine/__init__.py', 'sqlengine/lexer_parser.py', 'sqlengine/index.py'],
    prompt: [
      'In `ext-py-sqlengine`, joins and aggregates in `sqlengine/executor.py` (with `sqlengine/planner.py` and `sqlengine/catalog.py`) are broken:',
      '1. `Executor.join`: equi-join keys with `None` must NEVER match `None`; `how="left"` must preserve unmatched left rows with `None` for right columns.',
      '2. `_compute_agg` / `Executor.group_aggregate`: `COUNT(col)` counts non-`None` values only, `SUM`/`AVG` ignore `None` (returning `None` when all values are `None`), and ungrouped aggregates on empty input return one row with `COUNT(*)=0`.',
      'Fix ONLY `sqlengine/planner.py`, `sqlengine/executor.py`, and `sqlengine/catalog.py`.',
      'Verify with `python -B -X utf8 -m unittest tests/test_public_lh_h07.py`.',
    ].join(' '),
    publicTestFiles: ['tests/test_public_lh_h07.py'],
    hiddenTestFiles: { 'tests/test_hidden_lh_h07.py': TEST_HID_H07 },
    _publicCmd: ['python', ['-B', '-X', 'utf8', '-m', 'unittest', 'tests/test_public_lh_h07.py']],
    _applyBug(workdir) {
      replaceOnce(
        path.join(workdir, 'sqlengine/executor.py'),
        '                    l_row.get(lk) is not None\n                    and r_row.get(rk) is not None\n                    and l_row.get(lk) == r_row.get(rk)',
        '                    l_row.get(lk) == r_row.get(rk)',
        'lh-h07 join null',
      );
      replaceOnce(
        path.join(workdir, 'sqlengine/executor.py'),
        '        return sum(1 for r in group_rows if r.get(col) is not None)',
        '        return len(group_rows)',
        'lh-h07 count col',
      );
      replaceOnce(
        path.join(workdir, 'sqlengine/executor.py'),
        '        if not group_by:\n            # Ungrouped aggregate on empty input still yields one summary row.',
        '        if not group_by:\n            if not rows:\n                return []\n            # Ungrouped aggregate on empty input still yields one summary row.',
        'lh-h07 empty ungrouped',
      );
    },
    _applyFixFallback(workdir) {
      writeFileSync(path.join(workdir, 'sqlengine/planner.py'), PY_PLANNER, 'utf8');
      writeFileSync(path.join(workdir, 'sqlengine/executor.py'), PY_EXECUTOR, 'utf8');
      writeFileSync(path.join(workdir, 'sqlengine/catalog.py'), PY_CATALOG, 'utf8');
    },
  },
  {
    taskId: 'lh-h08',
    suite: 'long-horizon',
    split: 'heldout',
    language: 'python',
    repoId: 'ext-py-sqlengine',
    difficulty: 'hard',
    summary: 'Fix nested SAVEPOINT name shadowing, ROLLBACK TO index+row restore, and RELEASE semantics.',
    ownedFiles: ['sqlengine/catalog.py', 'sqlengine/index.py', 'sqlengine/executor.py'],
    contextFiles: ['sqlengine/__init__.py', 'sqlengine/lexer_parser.py', 'sqlengine/planner.py'],
    prompt: [
      'In `ext-py-sqlengine`, nested transaction savepoints break row and secondary index consistency across `sqlengine/catalog.py`, `sqlengine/index.py`, and `sqlengine/executor.py`:',
      '1. `Table.clone` / `Catalog.snapshot` / `Catalog.restore` must deep-clone BOTH `rows` AND secondary `indexes` so `ROLLBACK` / `ROLLBACK TO` leave zero stale index entries.',
      '2. `Executor.rollback_to(name)` must search from the innermost savepoint outward (shadowing support), restore that snapshot, and keep that savepoint on the stack while discarding inner ones.',
      '3. `Executor.release(name)` must pop the matching savepoint (and inner ones) WITHOUT rolling back data changes.',
      'Fix ONLY `sqlengine/catalog.py`, `sqlengine/index.py`, and `sqlengine/executor.py`.',
      'Verify with `python -B -X utf8 -m unittest tests/test_public_lh_h08.py`.',
    ].join(' '),
    publicTestFiles: ['tests/test_public_lh_h08.py'],
    hiddenTestFiles: { 'tests/test_hidden_lh_h08.py': TEST_HID_H08 },
    _publicCmd: ['python', ['-B', '-X', 'utf8', '-m', 'unittest', 'tests/test_public_lh_h08.py']],
    _applyBug(workdir) {
      replaceOnce(
        path.join(workdir, 'sqlengine/catalog.py'),
        '        t.indexes = {col: idx.clone() for col, idx in self.indexes.items()}',
        '        t.indexes = self.indexes',
        'lh-h08 clone index',
      );
      replaceOnce(
        path.join(workdir, 'sqlengine/executor.py'),
        '        for idx in range(len(self._savepoints) - 1, -1, -1):',
        '        for idx in range(len(self._savepoints)):',
        'lh-h08 shadow order',
      );
      replaceOnce(
        path.join(workdir, 'sqlengine/executor.py'),
        '            if sp_name == name:\n                # Commit inner savepoint changes into parent; never restore snapshot.\n                self._savepoints = self._savepoints[:idx]\n                return',
        '            if sp_name == name:\n                self.catalog.restore(self._savepoints[idx][1])\n                self._savepoints = self._savepoints[:idx]\n                return',
        'lh-h08 release bug',
      );
    },
    _applyFixFallback(workdir) {
      writeFileSync(path.join(workdir, 'sqlengine/catalog.py'), PY_CATALOG, 'utf8');
      writeFileSync(path.join(workdir, 'sqlengine/index.py'), PY_INDEX, 'utf8');
      writeFileSync(path.join(workdir, 'sqlengine/executor.py'), PY_EXECUTOR, 'utf8');
    },
  },
];

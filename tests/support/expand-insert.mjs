// Reuse the in-memory adapters' single-row handlers for multi-value statements.
export function expandInsert(db, sql, normalized, values) {
  const width = normalized.startsWith("insert into import_stage_row") ? 5 :
    normalized.startsWith("insert into import_issue") ? 7 : 0;
  if (!width || values.length <= width) return;
  if (values.length % width) throw new Error("Incomplete insert parameters");
  return (async () => {
    for (let i = 0; i < values.length; i += width) {
      await db.query(sql, values.slice(i, i + width));
    }
    return { rowCount: values.length / width, rows: [] };
  })();
}

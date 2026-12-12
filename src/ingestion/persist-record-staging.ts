import { FrameworkError } from "../errors.js";
import type { PreparedRecord } from "./types.js";
import {
  withTransaction,
  type PostgresQueryable,
} from "../db/postgres.js";

const batchSize = 500;

export type Queryable = PostgresQueryable;

export async function persistRecordStaging(
  db: PostgresQueryable,
  input: { importId:string; rows:PreparedRecord[]; alreadyClaimed?: boolean },
): Promise<{status:"VALIDATED"|"FAILED"; issueCount:number}> {
  const persist = async (transaction: PostgresQueryable) => {
    if (!input.alreadyClaimed) {
      const transition=await transaction.query(`update import_batch set status = 'VALIDATING', updated_at = clock_timestamp() where import_id = $1 and status = 'RECEIVED' returning import_id`,[input.importId]);
      if(transition.rowCount!==1) throw new FrameworkError("IMPORT_NOT_RESUMABLE", "Import must be in RECEIVED status before validation.");
    }
    for (let offset = 0; offset < input.rows.length; offset += batchSize) {
      const chunk = input.rows.slice(offset, offset + batchSize);
      const values: unknown[] = [];
      const tuples = chunk.map(row => {
        const n = values.length;
        values.push(input.importId, row.rowNumber, row.recordId?.trim() || null,
          JSON.stringify(row.sourceRow), JSON.stringify(row.rawSourceRow));
        return `($${n+1},$${n+2},$${n+3},$${n+4}::jsonb,$${n+5}::jsonb,'PENDING')`;
      });
      await transaction.query(`insert into import_stage_row
        (import_id,row_number,record_id,source_row,raw_source_row,validation_status)
        values ${tuples.join(",")}`, values);

      // Bound issues independently because one record can have many diagnostics.
      const issues: unknown[] = [];
      const placeholders: string[] = [];
      async function flushIssues() {
        if (!placeholders.length) return;
        await transaction.query(`insert into import_issue
          (import_id,row_number,record_id,issue_code,severity,field_key,detail)
          values ${placeholders.join(",")}`, issues.splice(0));
        placeholders.length = 0;
      }
      for (const row of chunk) {
        for (const diagnostic of row.diagnostics) {
          const n = issues.length;
          issues.push(input.importId, row.rowNumber, row.recordId?.trim() || null,
            diagnostic.code, diagnostic.severity, diagnostic.fieldKey ?? null, diagnostic.detail);
          placeholders.push(`($${n+1},$${n+2},$${n+3},$${n+4},$${n+5},$${n+6},$${n+7})`);
          if (placeholders.length === batchSize) await flushIssues();
        }
      }
      await flushIssues();
    }
    const invalidRows=input.rows.filter(r=>r.diagnostics.some(d=>d.severity==="ERROR")).map(r=>r.rowNumber);
    await transaction.query(`update import_stage_row set validation_status = case when row_number = any($2::bigint[]) then 'INVALID' else 'VALID' end where import_id = $1`,[input.importId,invalidRows]);
    const status:"FAILED"|"VALIDATED"=invalidRows.length>0?"FAILED":"VALIDATED";
    await transaction.query(`update import_batch set status = $2, updated_at = clock_timestamp() where import_id = $1`,[input.importId,status]);
    return {status,issueCount:input.rows.reduce((sum,row)=>sum+row.diagnostics.length,0)};
  };
  // A resume already holds the claim lock and must own the only COMMIT.
  return input.alreadyClaimed ? persist(db) : withTransaction(db, persist);
}

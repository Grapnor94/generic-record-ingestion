import { FrameworkError } from "../errors.js";
import type { PreparedRecord } from "./types.js";
import {
  withTransaction,
  type PostgresQueryable,
} from "../db/postgres.js";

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
    for(const row of input.rows){
      await transaction.query(`insert into import_stage_row (import_id, row_number, record_id, source_row, raw_source_row, validation_status) values ($1,$2,$3,$4::jsonb,$5::jsonb,'PENDING')`,[input.importId,row.rowNumber,row.recordId?.trim()||null,JSON.stringify(row.sourceRow),JSON.stringify(row.rawSourceRow)]);
      for(const diagnostic of row.diagnostics){
        await transaction.query(`insert into import_issue (import_id,row_number,record_id,issue_code,severity,field_key,detail) values ($1,$2,$3,$4,$5,$6,$7)`,[input.importId,row.rowNumber,row.recordId?.trim()||null,diagnostic.code,diagnostic.severity,diagnostic.fieldKey??null,diagnostic.detail]);
      }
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

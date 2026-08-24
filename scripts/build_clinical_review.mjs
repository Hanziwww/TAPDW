import fs from "node:fs/promises";
import path from "node:path";
import { FileBlob, SpreadsheetFile, Workbook } from "@oai/artifact-tool";

const [mode, ...args] = process.argv.slice(2);

function columnName(index) {
  let value = index + 1;
  let result = "";
  while (value > 0) {
    const remainder = (value - 1) % 26;
    result = String.fromCharCode(65 + remainder) + result;
    value = Math.floor((value - 1) / 26);
  }
  return result;
}

function dateValue(value) {
  if (!value || typeof value !== "string" || !/^\d{4}-\d{2}-\d{2}$/.test(value)) return value ?? null;
  return new Date(`${value}T00:00:00`);
}

function matrixFromRows(headers, rows) {
  return rows.map((row) => headers.map((header) => {
    const value = row[header];
    if (header === "real_surgery_date") return dateValue(value);
    if (value === undefined) return null;
    return value;
  }));
}

function applyWidths(sheet, headers) {
  const widths = {
    review_id: 38, hospital_number: 16, real_surgery_date: 14, encounter_id: 38,
    field_name: 24, registry_datetime: 22, chart_datetime: 22, difference_minutes: 18,
    current_source: 34, decision: 25, custom_time: 16, review_note: 32,
    canonical_administration_id: 38, generic_name: 24, current_status: 24,
    source_roles: 36, administration_time: 18, canonical_dose_value: 19,
    canonical_dose_unit: 18, reason_code: 42, exposure_status: 16,
    airway_device: 30, evidence_type: 30, start_time: 14, end_time: 14,
    duration_minutes: 18, calculation_method: 32, custom_start_time: 18,
    custom_end_time: 18,
  };
  headers.forEach((header, index) => {
    sheet.getRange(`${columnName(index)}:${columnName(index)}`).format.columnWidth = widths[header] ?? 18;
  });
}

function addReviewSheet(workbook, name, title, subtitle, headers, rows, tableName, decisions) {
  const sheet = workbook.worksheets.add(name);
  sheet.showGridLines = false;
  const lastCol = columnName(headers.length - 1);
  sheet.getRange(`A1:${lastCol}1`).merge();
  sheet.getRange("A1").values = [[title]];
  sheet.getRange(`A2:${lastCol}2`).merge();
  sheet.getRange("A2").values = [[subtitle]];
  sheet.getRange(`A1:${lastCol}1`).format = {
    fill: "#16324F", font: { bold: true, color: "#FFFFFF", size: 16 },
    verticalAlignment: "center",
  };
  sheet.getRange(`A1:${lastCol}1`).format.rowHeight = 30;
  sheet.getRange(`A2:${lastCol}2`).format = {
    fill: "#E7EEF5", font: { color: "#334155", italic: true }, wrapText: true,
  };
  sheet.getRange(`A4:${lastCol}4`).values = [headers];
  sheet.getRange(`A4:${lastCol}4`).format = {
    fill: "#2D6A8A", font: { bold: true, color: "#FFFFFF" }, wrapText: true,
    verticalAlignment: "center",
  };
  sheet.getRange(`A4:${lastCol}4`).format.rowHeight = 32;
  if (rows.length > 0) {
    const lastRow = rows.length + 4;
    sheet.getRange(`A5:${lastCol}${lastRow}`).values = matrixFromRows(headers, rows);
    const table = sheet.tables.add(`A4:${lastCol}${lastRow}`, true, tableName);
    table.style = "TableStyleMedium2";
    table.showBandedRows = true;
    table.showFilterButton = true;
    const dateIndex = headers.indexOf("real_surgery_date");
    if (dateIndex >= 0) sheet.getRange(`${columnName(dateIndex)}5:${columnName(dateIndex)}${lastRow}`).format.numberFormat = "yyyy-mm-dd";
    const diffIndex = headers.indexOf("difference_minutes");
    if (diffIndex >= 0) sheet.getRange(`${columnName(diffIndex)}5:${columnName(diffIndex)}${lastRow}`).format.numberFormat = "0.0";
    const doseIndex = headers.indexOf("canonical_dose_value");
    if (doseIndex >= 0) sheet.getRange(`${columnName(doseIndex)}5:${columnName(doseIndex)}${lastRow}`).format.numberFormat = "0.000";
    const decisionIndex = headers.indexOf("decision");
    if (decisionIndex >= 0) {
      const range = sheet.getRange(`${columnName(decisionIndex)}5:${columnName(decisionIndex)}${lastRow}`);
      range.dataValidation = { rule: { type: "list", values: decisions } };
      range.format.fill = "#FFF2CC";
      range.conditionalFormats.add("notContainsBlanks", {
        format: { fill: "#E2F0D9", font: { color: "#1F5132" } },
      });
    }
    for (const editable of ["custom_time", "custom_start_time", "custom_end_time", "review_note"]) {
      const index = headers.indexOf(editable);
      if (index >= 0) sheet.getRange(`${columnName(index)}5:${columnName(index)}${lastRow}`).format.fill = "#FFF9E6";
    }
  }
  applyWidths(sheet, headers);
  sheet.freezePanes.freezeRows(4);
  sheet.freezePanes.freezeColumns(4);
  return sheet;
}

async function build(payloadPath, outputPath, qaDir) {
  const payload = JSON.parse(await fs.readFile(payloadPath, "utf8"));
  const workbook = Workbook.create();
  const timeHeaders = [
    "review_id", "hospital_number", "real_surgery_date", "encounter_id", "field_name",
    "registry_datetime", "chart_datetime", "difference_minutes", "current_source", "decision",
    "custom_time", "review_note",
  ];
  const olvHeaders = [
    "review_id", "hospital_number", "real_surgery_date", "encounter_id", "exposure_status",
    "airway_device", "evidence_type", "start_time", "end_time", "duration_minutes",
    "calculation_method", "reason_code", "decision", "custom_start_time", "custom_end_time", "review_note",
  ];
  const medicationHeaders = [
    "review_id", "hospital_number", "real_surgery_date", "encounter_id", "canonical_administration_id",
    "generic_name", "current_status", "source_roles", "administration_time", "canonical_dose_value",
    "canonical_dose_unit", "reason_code", "decision", "review_note",
  ];
  addReviewSheet(
    workbook, "Time_Conflicts", "TAPDW 1.0 - Time Conflict Review",
    "Registry values remain provisional in revision 4. Complete the yellow decision cells; patient names are not included.",
    timeHeaders, payload.time_conflicts, "TimeConflictsTable",
    ["accept_registry", "accept_chart", "custom_time", "unresolved"],
  );
  addReviewSheet(
    workbook, "OLV_Review", "TAPDW 1.0 - One-Lung Ventilation Review",
    "Esophageal procedures use 70 minutes; mediastinal procedures use procedure duration minus 40 minutes; other double-lumen-tube cases use procedure duration minus 10 minutes. Bilateral-lung, conflicting, and invalid-input cases remain for review.",
    olvHeaders, payload.olv_review, "OLVReviewTable",
    ["accept_current", "confirm_no_olv", "confirm_olv", "custom_interval", "expert_excluded_duration", "unresolved"],
  );
  addReviewSheet(
    workbook, "Medication_Uncertain", "TAPDW 1.0 - Medication Review",
    "Standalone administered neostigmine counts as reversal. Non-target or uninterpretable mentions may be expert-excluded without being recoded as not administered.",
    medicationHeaders, payload.medication_uncertain, "MedicationUncertainTable",
    ["confirm_administered", "confirm_not_administered", "expert_excluded", "unresolved"],
  );
  const instructions = workbook.worksheets.add("Instructions");
  instructions.showGridLines = false;
  instructions.getRange("A1:B1").merge();
  instructions.getRange("A1").values = [["TAPDW 1.0 Restricted Clinical Review Instructions"]];
  instructions.getRange("A1:B1").format = {
    fill: "#16324F", font: { bold: true, color: "#FFFFFF", size: 16 },
  };
  instructions.getRange("A3:B3").values = [["Topic", "Instruction"]];
  instructions.getRange("A3:B3").format = { fill: "#2D6A8A", font: { bold: true, color: "#FFFFFF" } };
  instructions.getRange(`A4:B${payload.instructions.length + 3}`).values = payload.instructions;
  instructions.getRange(`A3:B${payload.instructions.length + 3}`).format.wrapText = true;
  instructions.getRange("A:A").format.columnWidth = 24;
  instructions.getRange("B:B").format.columnWidth = 92;
  instructions.freezePanes.freezeRows(3);

  await fs.mkdir(path.dirname(outputPath), { recursive: true });
  await fs.mkdir(qaDir, { recursive: true });
  const previews = [
    ["Time_Conflicts", "A1:L20"], ["OLV_Review", "A1:P20"],
    ["Medication_Uncertain", "A1:N20"], ["Instructions", "A1:B10"],
  ];
  for (const [sheetName, range] of previews) {
    const preview = await workbook.render({ sheetName, range, scale: 1, format: "png" });
    await fs.writeFile(path.join(qaDir, `${sheetName}.png`), new Uint8Array(await preview.arrayBuffer()));
  }
  const inspect = await workbook.inspect({
    kind: "table", range: "Time_Conflicts!A1:L12", include: "values,formulas",
    tableMaxRows: 12, tableMaxCols: 12, maxChars: 8000,
  });
  const errors = await workbook.inspect({
    kind: "match", searchTerm: "#REF!|#DIV/0!|#VALUE!|#NAME\\?|#N/A",
    options: { useRegex: true, maxResults: 300 }, summary: "final formula error scan",
  });
  await fs.writeFile(path.join(qaDir, "inspection.json"), JSON.stringify({
    inspect: inspect.ndjson, errors: errors.ndjson,
  }, null, 2));
  const output = await SpreadsheetFile.exportXlsx(workbook);
  await output.save(outputPath);
}

function adjudicateSheet(sheet, decisionForRow, noteForRow, allowedDecisions) {
  const used = sheet.getUsedRange(true);
  const values = used ? used.values : [];
  if (values.length < 5) return 0;
  const headers = values[3].map((value) => String(value ?? ""));
  const decisionIndex = headers.indexOf("decision");
  const noteIndex = headers.indexOf("review_note");
  if (decisionIndex < 0 || noteIndex < 0) throw new Error(`Missing decision columns in ${sheet.name}`);
  let count = 0;
  for (let rowIndex = 4; rowIndex < values.length; rowIndex += 1) {
    const row = Object.fromEntries(headers.map((header, index) => [header, values[rowIndex][index]]));
    if (!row.review_id) continue;
    sheet.getRange(`${columnName(decisionIndex)}${rowIndex + 1}`).values = [[decisionForRow(row)]];
    sheet.getRange(`${columnName(noteIndex)}${rowIndex + 1}`).values = [[noteForRow(row)]];
    count += 1;
  }
  if (count > 0) {
    sheet.getRange(`${columnName(decisionIndex)}5:${columnName(decisionIndex)}${count + 4}`).dataValidation = {
      rule: { type: "list", values: allowedDecisions },
    };
  }
  return count;
}

async function adjudicate(inputPath, outputPath, qaDir) {
  const input = await FileBlob.load(inputPath);
  const workbook = await SpreadsheetFile.importXlsx(input);
  const counts = {};
  counts.time_conflicts = adjudicateSheet(
    workbook.worksheets.getItem("Time_Conflicts"),
    () => "accept_registry",
    () => "Expert adjudication: the surgical registry is the authoritative time source.",
    ["accept_registry", "accept_chart", "custom_time", "unresolved"],
  );
  counts.olv_review = adjudicateSheet(
    workbook.worksheets.getItem("OLV_Review"),
    () => "expert_excluded_duration",
    (row) => `Expert adjudication: unsupported duration excluded; exposure evidence retained (${row.reason_code ?? "insufficient evidence"}).`,
    ["accept_current", "confirm_no_olv", "confirm_olv", "custom_interval", "expert_excluded_duration", "unresolved"],
  );
  counts.medication_uncertain = adjudicateSheet(
    workbook.worksheets.getItem("Medication_Uncertain"),
    (row) => String(row.generic_name ?? "") === "neostigmine" ? "confirm_administered" : "expert_excluded",
    (row) => {
      const generic = String(row.generic_name ?? "");
      if (generic === "neostigmine") return "Expert adjudication: standalone administered neostigmine counts as neuromuscular-block reversal.";
      if (generic === "piperacillin_tazobactam") return "Expert adjudication: antibiotic mention excluded from the targeted medication review; original uncertain observation retained.";
      return "Expert adjudication: insufficient evidence for administration; excluded from derived exposure without recoding as a negative administration.";
    },
    ["confirm_administered", "confirm_not_administered", "expert_excluded", "unresolved"],
  );
  await fs.mkdir(path.dirname(outputPath), { recursive: true });
  await fs.mkdir(qaDir, { recursive: true });
  for (const [sheetName, range] of [
    ["Time_Conflicts", "A1:L20"], ["OLV_Review", "A1:P20"],
    ["Medication_Uncertain", "A1:N20"], ["Instructions", "A1:B10"],
  ]) {
    const preview = await workbook.render({ sheetName, range, scale: 1, format: "png" });
    await fs.writeFile(path.join(qaDir, `${sheetName}.png`), new Uint8Array(await preview.arrayBuffer()));
  }
  const decisionInspect = await workbook.inspect({
    kind: "table", range: "Medication_Uncertain!A1:N32", include: "values,formulas",
    tableMaxRows: 32, tableMaxCols: 14, maxChars: 24000,
  });
  const errors = await workbook.inspect({
    kind: "match", searchTerm: "#REF!|#DIV/0!|#VALUE!|#NAME\\?|#N/A",
    options: { useRegex: true, maxResults: 300 }, summary: "adjudicated workbook formula error scan",
  });
  await fs.writeFile(path.join(qaDir, "inspection.json"), JSON.stringify({
    counts, decisionInspect: decisionInspect.ndjson, errors: errors.ndjson,
  }, null, 2));
  const output = await SpreadsheetFile.exportXlsx(workbook);
  await output.save(outputPath);
}

async function extract(workbookPath, outputPath) {
  const input = await FileBlob.load(workbookPath);
  const workbook = await SpreadsheetFile.importXlsx(input);
  const result = {};
  for (const sheetName of ["Time_Conflicts", "OLV_Review", "Medication_Uncertain"]) {
    const sheet = workbook.worksheets.getItem(sheetName);
    const used = sheet.getUsedRange(true);
    const values = used ? used.values : [];
    const headers = values.length >= 4 ? values[3].map((value) => String(value ?? "")) : [];
    const rows = values.slice(4).filter((row) => row.some((value) => value !== null && value !== ""));
    result[sheetName] = { headers, rows };
  }
  await fs.writeFile(outputPath, JSON.stringify(result, null, 2));
}

if (mode === "build") {
  if (args.length !== 3) throw new Error("build requires payload, output workbook, and QA directory");
  await build(args[0], args[1], args[2]);
} else if (mode === "extract") {
  if (args.length !== 2) throw new Error("extract requires workbook and output JSON");
  await extract(args[0], args[1]);
} else if (mode === "adjudicate") {
  if (args.length !== 3) throw new Error("adjudicate requires input workbook, output workbook, and QA directory");
  await adjudicate(args[0], args[1], args[2]);
} else {
  throw new Error(`Unknown mode: ${mode}`);
}

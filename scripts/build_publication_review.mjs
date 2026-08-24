import fs from "node:fs/promises";
import path from "node:path";
import { pathToFileURL } from "node:url";

const artifactModule = process.env.ARTIFACT_TOOL_MODULE;
if (!artifactModule) throw new Error("ARTIFACT_TOOL_MODULE is required");
const { SpreadsheetFile, Workbook } = await import(pathToFileURL(artifactModule).href);

const [payloadPath, outputPath, qaDir] = process.argv.slice(2);
if (!payloadPath || !outputPath || !qaDir) {
  throw new Error("payload, output workbook, and QA directory are required");
}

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

function matrix(headers, rows) {
  return rows.map((row) => headers.map((header) => row[header] ?? null));
}

function addSheet(workbook, spec) {
  const sheet = workbook.worksheets.add(spec.name);
  sheet.showGridLines = false;
  const lastCol = columnName(spec.headers.length - 1);
  sheet.getRange(`A1:${lastCol}1`).merge();
  sheet.getRange("A1").values = [[spec.title]];
  sheet.getRange(`A2:${lastCol}2`).merge();
  sheet.getRange("A2").values = [[spec.subtitle]];
  sheet.getRange(`A1:${lastCol}1`).format = {
    fill: "#16324F", font: { bold: true, color: "#FFFFFF", size: 15 }, verticalAlignment: "center",
  };
  sheet.getRange(`A2:${lastCol}2`).format = {
    fill: "#E7EEF5", font: { italic: true, color: "#334155" }, wrapText: true,
  };
  sheet.getRange(`A4:${lastCol}4`).values = [spec.headers];
  sheet.getRange(`A4:${lastCol}4`).format = {
    fill: "#2D6A8A", font: { bold: true, color: "#FFFFFF" }, wrapText: true,
  };
  if (spec.rows.length) {
    const lastRow = spec.rows.length + 4;
    sheet.getRange(`A5:${lastCol}${lastRow}`).values = matrix(spec.headers, spec.rows);
    const table = sheet.tables.add(`A4:${lastCol}${lastRow}`, true, `${spec.name.replace(/[^A-Za-z0-9]/g, "")}Table`);
    table.style = "TableStyleMedium2";
    for (const editable of spec.editable) {
      const index = spec.headers.indexOf(editable);
      if (index >= 0) sheet.getRange(`${columnName(index)}5:${columnName(index)}${lastRow}`).format.fill = "#FFF2CC";
    }
    for (const [field, values] of Object.entries(spec.validations ?? {})) {
      const index = spec.headers.indexOf(field);
      if (index >= 0) {
        sheet.getRange(`${columnName(index)}5:${columnName(index)}${lastRow}`).dataValidation = {
          rule: { type: "list", values },
        };
      }
    }
  }
  spec.headers.forEach((header, index) => {
    const long = ["evidence_reference_ids", "evidence_locator", "reviewer_note"].includes(header);
    sheet.getRange(`${columnName(index)}:${columnName(index)}`).format.columnWidth = long ? 38 : 18;
  });
  sheet.freezePanes.freezeRows(4);
  sheet.freezePanes.freezeColumns(Math.min(4, spec.headers.length));
  return sheet;
}

const payload = JSON.parse(await fs.readFile(payloadPath, "utf8"));
const workbook = Workbook.create();
const common = ["task_id", "hospital_number", "real_surgery_date", "encounter_id", "evidence_locator", "evidence_reference_ids"];

addSheet(workbook, {
  name: "Base_Sample", title: `TAPDW blinded base sample - ${payload.reviewer_label}`,
  subtitle: "Review source evidence only. Machine outputs and sampling strata are not included. Yellow cells are reviewer entries.",
  headers: [...common, "age_years_review", "sex_review", "asa_class_review", "anesthesia_method_review", "procedure_category_review", "reviewer_confidence", "reviewer_note"],
  rows: payload.base_sample,
  editable: ["age_years_review", "sex_review", "asa_class_review", "anesthesia_method_review", "procedure_category_review", "reviewer_confidence", "reviewer_note"],
  validations: { reviewer_confidence: ["high", "moderate", "low", "unresolved"] },
});

addSheet(workbook, {
  name: "Time_Conflicts", title: `TAPDW blinded time review - ${payload.reviewer_label}`,
  subtitle: "Registry and chart values are source observations; no canonical choice is shown.",
  headers: [...common, "field_name", "registry_source_time", "chart_source_time", "difference_minutes", "selected_source", "custom_time", "reviewer_confidence", "reviewer_note"],
  rows: payload.time_conflicts,
  editable: ["selected_source", "custom_time", "reviewer_confidence", "reviewer_note"],
  validations: {
    selected_source: ["registry", "chart", "custom", "unresolved"],
    reviewer_confidence: ["high", "moderate", "low", "unresolved"],
  },
});

addSheet(workbook, {
  name: "OLV_Review", title: `TAPDW blinded OLV review - ${payload.reviewer_label}`,
  subtitle: "Determine OLV exposure and, when supported, airway device and interval from source evidence.",
  headers: [...common, "olv_exposure_review", "airway_device_review", "start_time_review", "end_time_review", "interval_basis_review", "reviewer_confidence", "reviewer_note"],
  rows: payload.olv_review,
  editable: ["olv_exposure_review", "airway_device_review", "start_time_review", "end_time_review", "interval_basis_review", "reviewer_confidence", "reviewer_note"],
  validations: {
    olv_exposure_review: ["true", "false", "unknown", "unresolved"],
    interval_basis_review: ["explicit", "mixed", "sop_estimated", "not_estimable", "unresolved"],
    reviewer_confidence: ["high", "moderate", "low", "unresolved"],
  },
});

addSheet(workbook, {
  name: "Medication_Review", title: `TAPDW blinded medication review - ${payload.reviewer_label}`,
  subtitle: "Classify the source record without seeing the machine medication result.",
  headers: [...common, "medication_name_review", "administration_status_review", "dose_value_review", "dose_unit_review", "administration_phase_review", "reviewer_confidence", "reviewer_note"],
  rows: payload.medication_review,
  editable: ["medication_name_review", "administration_status_review", "dose_value_review", "dose_unit_review", "administration_phase_review", "reviewer_confidence", "reviewer_note"],
  validations: {
    administration_status_review: ["administered", "standby_not_administered", "uncertain", "unresolved"],
    administration_phase_review: ["intraoperative", "pacu", "postoperative_unknown", "unknown", "unresolved"],
    reviewer_confidence: ["high", "moderate", "low", "unresolved"],
  },
});

addSheet(workbook, {
  name: "Targeted_Review", title: `TAPDW targeted validation strata - ${payload.reviewer_label}`,
  subtitle: "Domain-specific tasks may overlap by encounter. Target labels name the requested source review, not a machine result.",
  headers: [...common, "target_domain", "target_subtype", "categorical_review", "numeric_review", "unit_review", "time_review", "reviewer_confidence", "reviewer_note"],
  rows: payload.targeted_review,
  editable: ["categorical_review", "numeric_review", "unit_review", "time_review", "reviewer_confidence", "reviewer_note"],
  validations: { reviewer_confidence: ["high", "moderate", "low", "unresolved"] },
});

const instructions = workbook.worksheets.add("Instructions");
instructions.showGridLines = false;
instructions.getRange("A1:B1").merge();
instructions.getRange("A1").values = [[`TAPDW double-blind review instructions - ${payload.reviewer_label}`]];
instructions.getRange("A1:B1").format = { fill: "#16324F", font: { bold: true, color: "#FFFFFF", size: 15 } };
instructions.getRange("A3:B3").values = [["Topic", "Instruction"]];
instructions.getRange("A3:B3").format = { fill: "#2D6A8A", font: { bold: true, color: "#FFFFFF" } };
instructions.getRange(`A4:B${payload.instructions.length + 3}`).values = payload.instructions;
instructions.getRange(`A3:B${payload.instructions.length + 3}`).format.wrapText = true;
instructions.getRange("A:A").format.columnWidth = 25;
instructions.getRange("B:B").format.columnWidth = 100;
instructions.freezePanes.freezeRows(3);

await fs.mkdir(path.dirname(outputPath), { recursive: true });
await fs.mkdir(qaDir, { recursive: true });
for (const [sheetName, range] of [["Base_Sample", "A1:M18"], ["Time_Conflicts", "A1:N18"], ["OLV_Review", "A1:N18"], ["Medication_Review", "A1:N18"], ["Targeted_Review", "A1:N18"], ["Instructions", "A1:B12"]]) {
  const preview = await workbook.render({ sheetName, range, scale: 1, format: "png" });
  await fs.writeFile(path.join(qaDir, `${sheetName}.png`), new Uint8Array(await preview.arrayBuffer()));
}
const errors = await workbook.inspect({
  kind: "match", searchTerm: "#REF!|#DIV/0!|#VALUE!|#NAME\\?|#N/A",
  options: { useRegex: true, maxResults: 300 }, summary: "formula error scan",
});
await fs.writeFile(path.join(qaDir, "inspection.json"), JSON.stringify({ errors: errors.ndjson }, null, 2));
const output = await SpreadsheetFile.exportXlsx(workbook);
await output.save(outputPath);

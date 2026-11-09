const { exec } = require('child_process');
const path = require('path');

const SPREADSHEET_ID = process.env.GOOGLE_SHEET_ID || "1uyKUcfMZ5U_DFmYVziIaQYK2c-4Ez_xJejV0dNnb0sg";
const SPREADSHEET_URL = `https://docs.google.com/spreadsheets/d/${SPREADSHEET_ID}/edit`;

function escapeCsvField(val) {
  if (val === null || val === undefined) return "";
  let str = String(val).replace(/\n/g, ' ').replace(/"/g, '""');
  // Escape literal comma with backslash for gsheets CLI:
  str = str.replace(/,/g, '\\,');
  return str;
}

/**
 * Appends a confirmed registration row directly to Google Sheets
 */
function appendRegistrationToSheet(reg) {
  return new Promise((resolve) => {
    const rowValues = [
      reg.reg_no,
      escapeCsvField(reg.full_name),
      reg.display_phone || reg.phone,
      escapeCsvField(reg.training_track),
      reg.batch_number,
      escapeCsvField(reg.district),
      escapeCsvField(reg.occupation || "N/A"),
      escapeCsvField(reg.ahmadullah_question || "কোনো প্রশ্ন নেই"),
      reg.amount_paid || 300,
      reg.payment_method || "BKASH",
      reg.trx_id
    ].join(',');

    const cmd = `gsheets mutate append ${SPREADSHEET_ID} "Sheet1" "${rowValues}"`;

    exec(cmd, { windowsHide: true }, (error, stdout, stderr) => {
      if (error) {
        console.error("Google Sheets sync error:", error.message);
        resolve({ success: false, error: error.message });
      } else {
        console.log(`[Google Sheets Connector] Synced ${reg.reg_no} successfully.`);
        resolve({ success: true, stdout });
      }
    });
  });
}

/**
 * Full sync all registrations to Google Sheets
 */
async function syncAllToGoogleSheets(registrations) {
  const confirmed = registrations.filter(r => r.payment_status === 'COMPLETED');
  let successCount = 0;

  for (const reg of confirmed) {
    const res = await appendRegistrationToSheet(reg);
    if (res.success) successCount++;
  }

  return {
    total: confirmed.length,
    synced: successCount,
    sheetUrl: SPREADSHEET_URL
  };
}

module.exports = {
  SPREADSHEET_ID,
  SPREADSHEET_URL,
  appendRegistrationToSheet,
  syncAllToGoogleSheets
};

const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

const LEDGER_FILE = process.env.VERCEL 
  ? path.join('/tmp', 'ledger.json') 
  : path.join(__dirname, '..', 'data', 'ledger.json');
const SEED_LEDGER_FILE = path.join(__dirname, '..', 'data', 'ledger.json');
const GATEWAY_SECRET = process.env.GATEWAY_SECRET || "sunnah_gateway_secret_2026_xyz";

// Load Permanent Ledger
function loadLedger() {
  try {
    if (!fs.existsSync(LEDGER_FILE)) {
      let initial;
      if (fs.existsSync(SEED_LEDGER_FILE)) {
        try {
          initial = JSON.parse(fs.readFileSync(SEED_LEDGER_FILE, 'utf-8'));
        } catch (e) {
          initial = { totalSettled: 0, transactions: [] };
        }
      } else {
        initial = { totalSettled: 0, transactions: [] };
      }
      try {
        fs.writeFileSync(LEDGER_FILE, JSON.stringify(initial, null, 2), 'utf-8');
      } catch (e) {
        console.warn("Could not write initial ledger to disk, continuing in memory:", e.message);
      }
      return initial;
    }
    return JSON.parse(fs.readFileSync(LEDGER_FILE, 'utf-8'));
  } catch (e) {
    console.error("Ledger read error:", e);
    return { totalSettled: 0, transactions: [] };
  }
}

function saveLedger(ledger) {
  try {
    fs.writeFileSync(LEDGER_FILE, JSON.stringify(ledger, null, 2), 'utf-8');
    return true;
  } catch (e) {
    console.error("Ledger save error:", e);
    return false;
  }
}

/**
 * Signs a payment payload with HMAC-SHA256
 */
function signTransaction(trxId, amount, phone) {
  return crypto.createHmac('sha256', GATEWAY_SECRET)
    .update(`${trxId}|${amount}|${phone}`)
    .digest('hex');
}

/**
 * Settles a payment in the permanent ledger
 */
function recordSettledTransaction({ trxId, regNo, amount, method, senderPhone, ip }) {
  const ledger = loadLedger();

  // Check duplicate
  const exists = ledger.transactions.find(t => t.trx_id === trxId);
  if (exists) {
    return { success: false, message: "Duplicate transaction detected in ledger." };
  }

  const signature = signTransaction(trxId, amount, senderPhone);

  const entry = {
    id: ledger.transactions.length + 1,
    trx_id: trxId,
    reg_no: regNo,
    amount: Number(amount) || 200,
    currency: "BDT",
    gateway_method: method.toUpperCase(),
    sender_phone: senderPhone,
    status: "SETTLED",
    signature,
    client_ip: ip || "127.0.0.1",
    settled_at: new Date().toISOString(),
    is_reconciled: true
  };

  ledger.transactions.push(entry);
  ledger.totalSettled = ledger.transactions.reduce((acc, t) => acc + t.amount, 0);
  saveLedger(ledger);

  return { success: true, entry };
}

/**
 * Reconcile ledger with confirmed registrations
 */
function reconcileWithDatabase(registrations) {
  const ledger = loadLedger();
  const confirmed = registrations.filter(r => r.payment_status === 'COMPLETED');

  let discrepancies = [];
  let matchedCount = 0;

  confirmed.forEach(r => {
    const foundInLedger = ledger.transactions.find(t => t.trx_id === r.trx_id);
    if (!foundInLedger) {
      discrepancies.push({
        type: "MISSING_IN_LEDGER",
        reg_no: r.reg_no,
        trx_id: r.trx_id
      });
    } else {
      matchedCount++;
    }
  });

  return {
    isFullyReconciled: discrepancies.length === 0,
    totalConfirmedInDB: confirmed.length,
    totalInLedger: ledger.transactions.length,
    matchedCount,
    totalFundsSettled: ledger.totalSettled,
    discrepancies
  };
}

module.exports = {
  loadLedger,
  recordSettledTransaction,
  reconcileWithDatabase,
  signTransaction
};

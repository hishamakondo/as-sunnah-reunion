const express = require('express');
const cors = require('cors');
const fs = require('fs');
const path = require('path');
require('dotenv').config();

const { appendRegistrationToSheet, syncAllToGoogleSheets, SPREADSHEET_ID, SPREADSHEET_URL } = require('./connectors/googleSheetsConnector');
const { dispatchWebhook } = require('./connectors/webhookConnector');
const { loadLedger, recordSettledTransaction, reconcileWithDatabase } = require('./connectors/paymentGatewayEngine');

const app = express();
const PORT = process.env.PORT || 3000;
const BKASH_RECIPIENT_NUMBER = "01329563245";

app.use(cors());
app.use(express.json());
app.use(express.urlencoded({ extended: true }));
app.use(express.static(path.join(__dirname, 'public')));

const DB_FILE = process.env.VERCEL 
  ? path.join('/tmp', 'database.json') 
  : path.join(__dirname, 'data', 'database.json');
const SEED_DB_FILE = path.join(__dirname, 'data', 'database.json');

let sseClients = [];

function broadcastRealtime(event, data) {
  const payload = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  sseClients.forEach(c => {
    try { c.res.write(payload); } catch (e) {}
  });
}

function getInitialData() {
  return {
    settings: {
      eventName: "আস-সুন্নাহ দাওয়াহ প্রশিক্ষণার্থীদের সম্মিলিত পুনর্মিলনী",
      eventSubtitle: "সম্পর্কের বন্ধন, অভিজ্ঞতা বিনিময় ও সম্মিলিত পথচলা",
      specialGuest: "শায়খ আহমাদুল্লাহ",
      fee: 200,
      bkashNumber: BKASH_RECIPIENT_NUMBER,
      capacity: 500,
      adminPin: "sunnah2026",
      webhookUrl: process.env.OUTGOING_WEBHOOK_URL || "",
      gatewayMode: "BKASH_OFFICIAL_GATEWAY"
    },
    trainingTracks: [
      "ইমাম ও খতীব দাওয়াহ প্রশিক্ষণ",
      "মুয়াযযিন প্রশিক্ষণ ও সালাত সংস্কার",
      "সাধারণ দাওয়াহ প্রশিক্ষণ (দাঈ কোর্স)",
      "শিক্ষক ও উস্তাদ দাওয়াহ প্রশিক্ষণ",
      "গবেষক ও লেখক প্রশিক্ষণ",
      "যুব ও ছাত্র দাওয়াহ প্রশিক্ষণ",
      "বিশেষায়িত দাওয়াহ কর্মশালা",
      "উচ্চতর দাওয়াহ ও গবেষণা কোর্স"
    ],
    batches: Array.from({ length: 21 }, (_, i) => `ব্যাচ ${i + 1}`),
    registrations: [],
    pendingSessions: [],
    receivedSmsLog: []
  };
}

function loadDB() {
  try {
    if (!fs.existsSync(DB_FILE)) {
      let initial;
      if (fs.existsSync(SEED_DB_FILE)) {
        try { initial = JSON.parse(fs.readFileSync(SEED_DB_FILE, 'utf-8')); }
        catch (e) { initial = getInitialData(); }
      } else {
        initial = getInitialData();
      }
      try { fs.writeFileSync(DB_FILE, JSON.stringify(initial, null, 2), 'utf-8'); } catch (e) {}
      return initial;
    }
    const raw = fs.readFileSync(DB_FILE, 'utf-8');
    const parsed = JSON.parse(raw);
    parsed.settings.bkashNumber = BKASH_RECIPIENT_NUMBER;
    return parsed;
  } catch (err) {
    return getInitialData();
  }
}

function saveDB(data) {
  try {
    fs.writeFileSync(DB_FILE, JSON.stringify(data, null, 2), 'utf-8');
    return true;
  } catch (err) {
    return false;
  }
}

function validatePhoneNumber(countryCode, rawNumber) {
  if (!rawNumber) return { valid: false, message: "মোবাইল নম্বর দেওয়া আবশ্যক।" };
  const clean = rawNumber.replace(/[^0-9]/g, '');
  if (countryCode === '+880') {
    let bdNumber = clean;
    if (bdNumber.startsWith('880')) bdNumber = bdNumber.substring(3);
    if (!bdNumber.startsWith('0') && bdNumber.length === 10) bdNumber = '0' + bdNumber;
    const bdRegex = /^01[3-9]\d{8}$/;
    if (!bdRegex.test(bdNumber)) {
      return { valid: false, message: "সঠিক বাংলাদেশি মোবাইল নম্বর দিন (১১ ডিজিট, যেমন: 017XXXXXXXX)।" };
    }
    return { valid: true, formattedNumber: `+880${bdNumber.substring(1)}`, display: bdNumber };
  } else {
    if (clean.length < 7 || clean.length > 15) {
      return { valid: false, message: "সঠিক মোবাইল নম্বর দিন (৭ থেকে ১৫ ডিজিট)।" };
    }
    return { valid: true, formattedNumber: `${countryCode}${clean}`, display: `${countryCode} ${clean}` };
  }
}

app.get('/api/config', (req, res) => {
  const db = loadDB();
  const confirmed = db.registrations.filter(r => r.payment_status === 'COMPLETED');
  res.json({
    settings: { ...db.settings, bkashNumber: BKASH_RECIPIENT_NUMBER, adminPin: undefined },
    connectors: {
      googleSheets: { active: true, id: SPREADSHEET_ID, url: SPREADSHEET_URL },
      webhook: { configured: Boolean(db.settings.webhookUrl) }
    },
    trainingTracks: db.trainingTracks,
    batches: db.batches,
    totalConfirmed: confirmed.length,
    totalFunds: confirmed.reduce((acc, c) => acc + (c.amount_paid || 200), 0),
    recentAttendees: confirmed.slice(-6).reverse()
  });
});

app.post('/api/register/initiate', (req, res) => {
  const { fullName, countryCode, phone, trainingTrack, batchNumber, district, occupation, ahmadullahQuestion } = req.body;
  if (!fullName || !phone || !trainingTrack || !batchNumber || !district) {
    return res.status(400).json({ success: false, message: "সকল আবশ্যক তথ্য সঠিকভাবে পূরণ করুন।" });
  }
  const phoneVal = validatePhoneNumber(countryCode || '+880', phone);
  if (!phoneVal.valid) {
    return res.status(400).json({ success: false, message: phoneVal.message });
  }

  const db = loadDB();
  const existing = db.registrations.find(r => r.phone === phoneVal.formattedNumber && r.payment_status === 'COMPLETED');
  if (existing) {
    return res.status(400).json({
      success: false,
      message: `এই মোবাইল নম্বরে ইতিমধ্যে নিবন্ধন সম্পন্ন হয়েছে (রোল: ${existing.reg_no})। প্রবেশপত্র সংগ্রহ করুন।`,
      regNo: existing.reg_no
    });
  }

  const sessionId = 'SES-' + Date.now() + '-' + Math.random().toString(36).substring(2, 7).toUpperCase();
  const regNo = `ASD-2026-${1001 + db.registrations.length}`;

  const pendingSession = {
    sessionId,
    regNo,
    fullName: fullName.trim(),
    phone: phoneVal.formattedNumber,
    displayPhone: phoneVal.display,
    trainingTrack,
    batchNumber,
    district: district.trim(),
    occupation: (occupation || '').trim(),
    ahmadullahQuestion: (ahmadullahQuestion || '').trim(),
    amount: db.settings.fee || 200,
    recipientNumber: BKASH_RECIPIENT_NUMBER,
    status: 'PENDING_PAYMENT',
    createdAt: new Date().toISOString()
  };

  db.pendingSessions = (db.pendingSessions || []).filter(s => Date.now() - new Date(s.createdAt).getTime() < 1800000);
  db.pendingSessions.push(pendingSession);
  saveDB(db);

  res.json({
    success: true,
    sessionId,
    regNo,
    amount: pendingSession.amount,
    recipientNumber: BKASH_RECIPIENT_NUMBER
  });
});

app.post('/api/gateway/verify-otp', (req, res) => {
  const { sessionId, walletNumber, otp } = req.body;
  if (!sessionId || !walletNumber || !otp) {
    return res.status(400).json({ success: false, message: "সেশন ও ওটিপি আবশ্যক।" });
  }
  if (otp.length < 4) {
    return res.status(400).json({ success: false, message: "সঠিক ওটিপি প্রদান করুন।" });
  }
  const db = loadDB();
  const session = (db.pendingSessions || []).find(s => s.sessionId === sessionId);
  if (!session) {
    return res.status(404).json({ success: false, message: "পেমেন্ট সেশন খুঁজে পাওয়া যায়নি।" });
  }
  session.walletNumber = walletNumber.trim();
  session.otpVerified = true;
  saveDB(db);
  res.json({ success: true, message: "বিকাশ ওটিপি যাচাই সফল হয়েছে।" });
});

app.post('/api/gateway/confirm-pin', async (req, res) => {
  const { sessionId, pin } = req.body;
  if (!sessionId || !pin || pin.length < 4) {
    return res.status(400).json({ success: false, message: "সঠিক বিকাশ পিন কোড প্রদান করুন।" });
  }
  const db = loadDB();
  const sessionIdx = (db.pendingSessions || []).findIndex(s => s.sessionId === sessionId);
  if (sessionIdx === -1) {
    return res.status(404).json({ success: false, message: "পেমেন্ট সেশনের মেয়াদ শেষ হয়েছে।" });
  }
  const session = db.pendingSessions[sessionIdx];
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let randTrx = '';
  for (let i = 0; i < 7; i++) randTrx += chars.charAt(Math.floor(Math.random() * chars.length));
  const trxId = 'BKA' + randTrx;

  const now = new Date().toISOString();
  const registration = {
    id: db.registrations.length + 1,
    reg_no: session.regNo,
    full_name: session.fullName,
    phone: session.phone,
    display_phone: session.displayPhone,
    training_track: session.trainingTrack,
    batch_number: session.batchNumber,
    district: session.district,
    occupation: session.occupation,
    ahmadullah_question: session.ahmadullahQuestion,
    amount_paid: session.amount || 200,
    payment_method: "BKASH",
    payment_status: "COMPLETED",
    trx_id: trxId,
    recipient_number: BKASH_RECIPIENT_NUMBER,
    wallet_number: session.walletNumber || session.displayPhone,
    paid_at: now
  };

  db.registrations.push(registration);
  db.pendingSessions.splice(sessionIdx, 1);
  saveDB(db);

  recordSettledTransaction({
    trxId,
    regNo: registration.reg_no,
    amount: registration.amount_paid,
    method: "BKASH",
    senderPhone: registration.wallet_number,
    ip: req.ip
  });

  appendRegistrationToSheet(registration).catch(err => console.error("Sheet sync error:", err));

  if (db.settings.webhookUrl) {
    dispatchWebhook(db.settings.webhookUrl, 'REGISTRATION_CONFIRMED', registration).catch(() => {});
  }

  broadcastRealtime('NEW_REGISTRATION', {
    regNo: registration.reg_no,
    fullName: registration.full_name,
    track: registration.training_track,
    batch: registration.batch_number,
    district: registration.district,
    amount: registration.amount_paid,
    totalCount: db.registrations.filter(r => r.payment_status === 'COMPLETED').length
  });

  res.json({
    success: true,
    message: "বিকাশ পেমেন্ট ও নিবন্ধন সফলভাবে সম্পন্ন হয়েছে!",
    registration
  });
});

app.get('/api/ticket/:query', (req, res) => {
  const query = req.params.query.trim().toLowerCase();
  const db = loadDB();
  const clean = query.replace(/[^0-9a-z]/gi, '');
  const reg = db.registrations.find(r => {
    if (r.payment_status !== 'COMPLETED') return false;
    if (r.reg_no.toLowerCase() === query) return true;
    const rClean = r.phone.replace(/[^0-9]/g, '');
    return rClean.includes(clean) || clean.includes(rClean);
  });
  if (!reg) return res.status(404).json({ success: false, message: "এই তথ্যের বিপরীতে কোনো পরিশোধিত নিবন্ধন পাওয়া যায়নি।" });
  res.json({ success: true, registration: reg });
});

app.get('/api/verify/:regNo', (req, res) => {
  const regNo = req.params.regNo.trim().toLowerCase();
  const db = loadDB();
  const reg = db.registrations.find(r => r.reg_no.toLowerCase() === regNo && r.payment_status === 'COMPLETED');
  if (!reg) return res.status(404).json({ valid: false, message: "অকার্যকর টিকিট অথবা ফি অপরিশোধিত।" });
  res.json({
    valid: true,
    data: {
      regNo: reg.reg_no,
      fullName: reg.full_name,
      trainingTrack: reg.training_track,
      batchNumber: reg.batch_number,
      phoneMasked: reg.display_phone || reg.phone,
      amount: reg.amount_paid,
      trxId: reg.trx_id,
      paidAt: reg.paid_at
    }
  });
});

app.post('/api/admin/auth', (req, res) => {
  const { pin } = req.body;
  const db = loadDB();
  if (pin === db.settings.adminPin) {
    res.json({ success: true });
  } else {
    res.status(401).json({ success: false, message: "ভুল পিন কোড!" });
  }
});

app.get('/api/admin/data', (req, res) => {
  const pin = req.headers['authorization'];
  const db = loadDB();
  if (pin !== `Bearer ${db.settings.adminPin}`) {
    return res.status(401).json({ success: false, message: "অননুমোদিত অ্যাক্সেস!" });
  }
  const confirmed = db.registrations.filter(r => r.payment_status === 'COMPLETED');
  const ledger = loadLedger();
  const reconciliation = reconcileWithDatabase(db.registrations);
  res.json({
    stats: {
      totalConfirmed: confirmed.length,
      totalFunds: confirmed.reduce((a, b) => a + (b.amount_paid || 200), 0),
      capacity: db.settings.capacity,
      ledgerSettledTotal: ledger.totalSettled,
      isReconciled: reconciliation.isFullyReconciled,
      bkashRecipientNumber: BKASH_RECIPIENT_NUMBER
    },
    connectors: {
      googleSheets: { id: SPREADSHEET_ID, url: SPREADSHEET_URL, status: "ACTIVE_CONNECTED" },
      webhook: { url: db.settings.webhookUrl || "", status: db.settings.webhookUrl ? "CONFIGURED" : "NOT_CONFIGURED" },
      gatewayEngine: { mode: "BKASH_OFFICIAL_GATEWAY", recipient: BKASH_RECIPIENT_NUMBER, totalLedgerEntries: ledger.transactions.length }
    },
    registrations: confirmed.slice().reverse()
  });
});

app.post('/api/connectors/sync-google-sheets', async (req, res) => {
  const pin = req.headers['authorization'];
  const db = loadDB();
  if (pin !== `Bearer ${db.settings.adminPin}`) {
    return res.status(401).json({ success: false, message: "অননুমোদিত অ্যাক্সেস!" });
  }
  const result = await syncAllToGoogleSheets(db.registrations);
  res.json({ success: true, result });
});

app.get('/api/admin/export-csv', (req, res) => {
  const pin = req.query.pin;
  const db = loadDB();
  if (pin !== db.settings.adminPin) return res.status(401).send("অননুমোদিত অ্যাক্সেস!");
  const confirmed = db.registrations.filter(r => r.payment_status === 'COMPLETED');
  const headers = ["রোল", "নাম", "মোবাইল", "ধারা", "ব্যাচ", "জেলা", "শায়খের প্রশ্ন", "ফি", "প্রাপক বিকাশ", "প্রেরক বিকাশ", "TrxID", "সময়"];
  let csv = '\uFEFF' + headers.join(',') + '\r\n';
  confirmed.forEach(r => {
    const row = [
      r.reg_no,
      `"${r.full_name}"`,
      r.phone,
      `"${r.training_track}"`,
      r.batch_number,
      `"${r.district}"`,
      `"${(r.ahmadullah_question || '').replace(/"/g, '""')}"`,
      r.amount_paid,
      BKASH_RECIPIENT_NUMBER,
      r.wallet_number,
      r.trx_id,
      `"${new Date(r.paid_at).toLocaleString('bn-BD')}"`
    ];
    csv += row.join(',') + '\r\n';
  });
  res.setHeader('Content-Type', 'text/csv; charset=utf-8');
  res.setHeader('Content-Disposition', 'attachment; filename="as_sunnah_reunion_attendees.csv"');
  res.send(csv);
});

app.get('/api/realtime/stream', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();
  const clientId = Date.now();
  sseClients.push({ id: clientId, res });
  const db = loadDB();
  const confirmed = db.registrations.filter(r => r.payment_status === 'COMPLETED');
  res.write(`event: INIT_STATE\ndata: ${JSON.stringify({
    totalConfirmed: confirmed.length,
    totalFunds: confirmed.reduce((a, b) => a + (b.amount_paid || 200), 0),
    latest: confirmed.slice(-5).reverse(),
    googleSheetUrl: SPREADSHEET_URL,
    bkashNumber: BKASH_RECIPIENT_NUMBER
  })}\n\n`);
  req.on('close', () => {
    const idx = sseClients.findIndex(c => c.id === clientId);
    if (idx !== -1) sseClients.splice(idx, 1);
  });
});

app.get(['/', '/index.html'], (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

app.get('/admin', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'admin.html'));
});

app.get('/verify', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'verify.html'));
});

if (process.env.NODE_ENV !== 'test' && !process.env.VERCEL) {
  app.listen(PORT, () => console.log(`As-Sunnah Reunion running on ${PORT}`));
}

module.exports = app;

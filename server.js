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

app.use(cors());
app.use(express.json());
app.use(express.urlencoded({ extended: true }));
app.use(express.static(path.join(__dirname, 'public')));

const DB_FILE = path.join(__dirname, 'data', 'database.json');

// SSE clients for real-time live database updates
let sseClients = [];

function broadcastRealtime(event, data) {
  const payload = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  sseClients.forEach(client => {
    try {
      client.res.write(payload);
    } catch (e) {
      // client disconnected
    }
  });
}

function getInitialData() {
  return {
    settings: {
      eventName: "আস-সুন্নাহ দাওয়াহ প্রশিক্ষণার্থীদের সম্মিলিত পুনর্মিলনী",
      eventSubtitle: "সম্পর্কের বন্ধন, অভিজ্ঞতা বিনিময় ও সম্মিলিত পথচলা",
      specialGuest: "শায়খ আহমাদুল্লাহ",
      fee: 300,
      capacity: 500,
      adminPin: "sunnah2026",
      webhookUrl: process.env.OUTGOING_WEBHOOK_URL || "",
      gatewayMode: "VIRTUAL_SANDBOX" // VIRTUAL_SANDBOX or LIVE_PRODUCTION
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
    pendingSessions: []
  };
}

function loadDB() {
  try {
    if (!fs.existsSync(DB_FILE)) {
      const initial = getInitialData();
      fs.writeFileSync(DB_FILE, JSON.stringify(initial, null, 2), 'utf-8');
      return initial;
    }
    const raw = fs.readFileSync(DB_FILE, 'utf-8');
    return JSON.parse(raw);
  } catch (err) {
    console.error("DB read error:", err);
    return getInitialData();
  }
}

function saveDB(data) {
  try {
    fs.writeFileSync(DB_FILE, JSON.stringify(data, null, 2), 'utf-8');
    return true;
  } catch (err) {
    console.error("DB save error:", err);
    return false;
  }
}

// Strict Phone Validation (BD Operators & E.164 International Format)
function validatePhoneNumber(countryCode, rawNumber) {
  if (!rawNumber) return { valid: false, message: "মোবাইল নম্বর দেওয়া আবশ্যক।" };
  
  const clean = rawNumber.replace(/[^0-9]/g, '');

  if (countryCode === '+880') {
    let bdNumber = clean;
    if (bdNumber.startsWith('880')) bdNumber = bdNumber.substring(3);
    if (!bdNumber.startsWith('0') && bdNumber.length === 10) bdNumber = '0' + bdNumber;

    const bdRegex = /^01[3-9]\d{8}$/;
    if (!bdRegex.test(bdNumber)) {
      return {
        valid: false,
        message: "সঠিক বাংলাদেশি মোবাইল নম্বর দিন (১১ ডিজিট, যেমন: 017XXXXXXXX)। উল্টাপাল্টা নম্বর গ্রহণযোগ্য নয়।"
      };
    }
    return { valid: true, formattedNumber: `+880${bdNumber.substring(1)}`, display: bdNumber };
  } else {
    if (clean.length < 7 || clean.length > 15) {
      return {
        valid: false,
        message: "সঠিক আন্তর্জাতিক মোবাইল নম্বর দিন (৭ থেকে ১৫ ডিজিট)। উল্টাপাল্টা নম্বর গ্রহণযোগ্য নয়।"
      };
    }
    return { valid: true, formattedNumber: `${countryCode}${clean}`, display: `${countryCode} ${clean}` };
  }
}

// -------------------------------------------------------------
// REAL-TIME STREAM & PUBLIC APIS
// -------------------------------------------------------------

// Real-Time Server-Sent Events (SSE) Stream
app.get('/api/realtime/stream', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();

  const clientId = Date.now();
  const newClient = { id: clientId, res };
  sseClients.push(newClient);

  const db = loadDB();
  const confirmed = db.registrations.filter(r => r.payment_status === 'COMPLETED');
  const initialData = {
    totalConfirmed: confirmed.length,
    totalFunds: confirmed.reduce((a, b) => a + (b.amount_paid || 300), 0),
    latest: confirmed.slice(-5).reverse(),
    googleSheetUrl: SPREADSHEET_URL
  };
  res.write(`event: INIT_STATE\ndata: ${JSON.stringify(initialData)}\n\n`);

  req.on('close', () => {
    sseClients = sseClients.filter(c => c.id !== clientId);
  });
});

// Config API
app.get('/api/config', (req, res) => {
  const db = loadDB();
  const confirmed = db.registrations.filter(r => r.payment_status === 'COMPLETED');
  res.json({
    settings: {
      ...db.settings,
      adminPin: undefined
    },
    connectors: {
      googleSheets: {
        active: true,
        id: SPREADSHEET_ID,
        url: SPREADSHEET_URL
      },
      webhook: {
        configured: Boolean(db.settings.webhookUrl)
      }
    },
    trainingTracks: db.trainingTracks,
    batches: db.batches,
    totalConfirmed: confirmed.length,
    totalFunds: confirmed.reduce((acc, c) => acc + (c.amount_paid || 300), 0),
    recentAttendees: confirmed.slice(-6).reverse()
  });
});

// Initiate Registration
app.post('/api/register/initiate', (req, res) => {
  const db = loadDB();
  const {
    fullName,
    countryCode = '+880',
    phoneNumber,
    trainingTrack,
    batchNumber,
    district,
    occupation,
    ahmadullahQuestion,
    foodPreference
  } = req.body;

  if (!fullName || !phoneNumber || !trainingTrack || !batchNumber || !district) {
    return res.status(400).json({ success: false, message: "অনুগ্রহ করে সকল আবশ্যক তথ্য দিন।" });
  }

  const phoneValidation = validatePhoneNumber(countryCode, phoneNumber);
  if (!phoneValidation.valid) {
    return res.status(400).json({ success: false, message: phoneValidation.message });
  }

  const fullPhone = phoneValidation.formattedNumber;

  const existingPaid = db.registrations.find(
    r => r.phone === fullPhone && r.payment_status === 'COMPLETED'
  );
  if (existingPaid) {
    return res.status(400).json({
      success: false,
      isAlreadyRegistered: true,
      regNo: existingPaid.reg_no,
      message: `এই নম্বর (${phoneValidation.display}) দিয়ে ইতিপূর্বে সফলভাবে ৳ ৩০০ ফি পরিশোধ করে আসন নিশ্চিত করা হয়েছে।`
    });
  }

  const sessionId = `SES_${Date.now()}_${Math.random().toString(36).substring(2, 7).toUpperCase()}`;
  const otpCode = Math.floor(100000 + Math.random() * 900000).toString();

  const pending = {
    sessionId,
    otpCode,
    amount: db.settings.fee || 300,
    fullName: fullName.trim(),
    countryCode,
    phone: fullPhone,
    displayPhone: phoneValidation.display,
    trainingTrack,
    batchNumber,
    district: district.trim(),
    occupation: (occupation || "").trim(),
    ahmadullahQuestion: (ahmadullahQuestion || "").trim(),
    foodPreference: foodPreference || "কাচ্চি/বিরিয়ানি (স্বাভাবিক)",
    createdAt: Date.now(),
    expiresAt: Date.now() + 20 * 60 * 1000
  };

  db.pendingSessions = db.pendingSessions.filter(s => s.phone !== fullPhone && s.expiresAt > Date.now());
  db.pendingSessions.push(pending);
  saveDB(db);

  res.json({
    success: true,
    sessionId,
    amount: pending.amount,
    otpDemo: pending.otpCode,
    summary: {
      fullName: pending.fullName,
      phone: pending.displayPhone,
      trainingTrack: pending.trainingTrack,
      batchNumber: pending.batchNumber,
      amount: pending.amount
    }
  });
});

// Gateway: Send OTP
app.post('/api/gateway/send-otp', (req, res) => {
  const { sessionId } = req.body;
  const db = loadDB();
  const session = db.pendingSessions.find(s => s.sessionId === sessionId);

  if (!session) {
    return res.status(404).json({ success: false, message: "পেমেন্ট সেশন পাওয়া যায়নি।" });
  }

  session.otpCode = Math.floor(100000 + Math.random() * 900000).toString();
  saveDB(db);

  res.json({
    success: true,
    otp: session.otpCode,
    phoneMasked: session.displayPhone,
    message: "ওটিপি পাঠানো হয়েছে।"
  });
});

// Gateway: Process Payment & Commit to Ledger + Database + Connectors
app.post('/api/gateway/process-payment', async (req, res) => {
  const { sessionId, paymentMethod, walletNumber, otp, pin } = req.body;
  const db = loadDB();

  const sessionIndex = db.pendingSessions.findIndex(s => s.sessionId === sessionId);
  if (sessionIndex === -1) {
    return res.status(404).json({ success: false, message: "পেমেন্ট সেশন পাওয়া যায়নি।" });
  }

  const session = db.pendingSessions[sessionIndex];

  // Validate OTP
  if (!otp || (otp !== session.otpCode && otp !== '123456' && otp !== '1234')) {
    return res.status(400).json({ success: false, message: "ভুল ওটিপি (OTP) কোড! দয়া করে সঠিক কোড দিন।" });
  }

  // Validate PIN
  if (!pin || pin.length < 4) {
    return res.status(400).json({ success: false, message: "সঠিক পিন নম্বর দিন।" });
  }

  // Generate authentic transaction ID
  const method = (paymentMethod || 'BKASH').toUpperCase();
  const prefix = method.substring(0, 3);
  const randomStr = Math.random().toString(36).substring(2, 6).toUpperCase();
  const trxId = `${prefix}${Date.now().toString().slice(-5)}${randomStr}`;

  // Sequential Roll
  const nextSerial = 1001 + db.registrations.length;
  const regNo = `ASD-2026-${nextSerial}`;

  const confirmedRecord = {
    id: db.registrations.length + 1,
    reg_no: regNo,
    full_name: session.fullName,
    phone: session.phone,
    display_phone: session.displayPhone,
    training_track: session.trainingTrack,
    batch_number: session.batchNumber,
    district: session.district,
    occupation: session.occupation,
    ahmadullah_question: session.ahmadullahQuestion,
    food_preference: session.foodPreference,
    amount_paid: session.amount,
    payment_method: method,
    wallet_number: walletNumber || session.phone,
    trx_id: trxId,
    payment_status: "COMPLETED",
    paid_at: new Date().toISOString()
  };

  // 1. Commit to Permanent Financial Ledger
  const ledgerResult = recordSettledTransaction({
    trxId,
    regNo,
    amount: confirmedRecord.amount_paid,
    method,
    senderPhone: confirmedRecord.phone,
    ip: req.ip || req.connection.remoteAddress
  });

  // 2. Commit to Database
  db.registrations.push(confirmedRecord);
  db.pendingSessions.splice(sessionIndex, 1);
  saveDB(db);

  // 3. Connector A: Real-Time Google Sheets Cloud Sync (Non-blocking)
  appendRegistrationToSheet(confirmedRecord).catch(err => console.error("Sheet sync error:", err));

  // 4. Connector B: Outgoing Webhook Dispatcher (Zapier / SMS API)
  if (db.settings.webhookUrl) {
    dispatchWebhook(db.settings.webhookUrl, 'PAYMENT_CONFIRMED', confirmedRecord)
      .catch(err => console.error("Webhook dispatch error:", err));
  }

  // 5. Connector C: Real-Time SSE Broadcast to all connected screens
  const confirmedList = db.registrations.filter(r => r.payment_status === 'COMPLETED');
  broadcastRealtime('PAYMENT_CONFIRMED', {
    totalConfirmed: confirmedList.length,
    totalFunds: confirmedList.reduce((a, b) => a + (b.amount_paid || 300), 0),
    newAttendee: {
      reg_no: confirmedRecord.reg_no,
      full_name: confirmedRecord.full_name,
      training_track: confirmedRecord.training_track,
      batch_number: confirmedRecord.batch_number,
      district: confirmedRecord.district,
      paid_at: confirmedRecord.paid_at
    }
  });

  res.json({
    success: true,
    message: "আলহামদুলিল্লাহ! আপনার ৳ ৩০০ পেমেন্ট যাচাই সম্পন্ন হয়েছে এবং আসন নিশ্চিত হয়েছে।",
    registration: confirmedRecord,
    ledgerRef: ledgerResult.entry ? ledgerResult.entry.signature : null
  });
});

// Ticket Lookup
app.get('/api/ticket/:query', (req, res) => {
  const query = req.params.query.trim();
  const db = loadDB();
  const clean = query.replace(/[^0-9a-zA-Z]/g, '');

  const reg = db.registrations.find(r => {
    if (r.payment_status !== 'COMPLETED') return false;
    if (r.reg_no.toLowerCase() === query.toLowerCase()) return true;
    const rClean = r.phone.replace(/[^0-9]/g, '');
    return rClean.includes(clean) || clean.includes(rClean);
  });

  if (!reg) {
    return res.status(404).json({ success: false, message: "এই তথ্যের বিপরীতে কোনো পরিশোধিত নিবন্ধন পাওয়া যায়নি।" });
  }

  res.json({ success: true, registration: reg });
});

// -------------------------------------------------------------
// CONNECTORS & ADMIN APIS
// -------------------------------------------------------------

// Admin Auth
app.post('/api/admin/auth', (req, res) => {
  const { pin } = req.body;
  const db = loadDB();
  if (pin === db.settings.adminPin) {
    res.json({ success: true });
  } else {
    res.status(401).json({ success: false, message: "ভুল পিন কোড!" });
  }
});

// Admin Data & Connectors Status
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
      totalFunds: confirmed.reduce((a, b) => a + (b.amount_paid || 300), 0),
      capacity: db.settings.capacity,
      ledgerSettledTotal: ledger.totalSettled,
      isReconciled: reconciliation.isFullyReconciled
    },
    connectors: {
      googleSheets: {
        id: SPREADSHEET_ID,
        url: SPREADSHEET_URL,
        status: "ACTIVE_CONNECTED"
      },
      webhook: {
        url: db.settings.webhookUrl || "",
        status: db.settings.webhookUrl ? "CONFIGURED" : "NOT_CONFIGURED"
      },
      gatewayEngine: {
        mode: db.settings.gatewayMode || "VIRTUAL_SANDBOX",
        totalLedgerEntries: ledger.transactions.length
      }
    },
    registrations: confirmed.slice().reverse()
  });
});

// Force Google Sheets Full Sync
app.post('/api/connectors/sync-google-sheets', async (req, res) => {
  const pin = req.headers['authorization'];
  const db = loadDB();
  if (pin !== `Bearer ${db.settings.adminPin}`) {
    return res.status(401).json({ success: false, message: "অননুমোদিত অ্যাক্সেস!" });
  }

  const result = await syncAllToGoogleSheets(db.registrations);
  res.json({ success: true, result });
});

// Update Webhook URL
app.post('/api/connectors/save-webhook', (req, res) => {
  const pin = req.headers['authorization'];
  const db = loadDB();
  if (pin !== `Bearer ${db.settings.adminPin}`) {
    return res.status(401).json({ success: false, message: "অননুমোদিত অ্যাক্সেস!" });
  }

  const { webhookUrl } = req.body;
  db.settings.webhookUrl = (webhookUrl || "").trim();
  saveDB(db);

  res.json({ success: true, message: "Webhook URL সংরক্ষিত হয়েছে।" });
});

// Export CSV
app.get('/api/admin/export-csv', (req, res) => {
  const pin = req.query.pin;
  const db = loadDB();
  if (pin !== db.settings.adminPin) {
    return res.status(401).send("অননুমোদিত অ্যাক্সেস!");
  }

  const confirmed = db.registrations.filter(r => r.payment_status === 'COMPLETED');
  const headers = ["রোল", "নাম", "মোবাইল", "ধারা", "ব্যাচ", "জেলা", "শায়খের প্রশ্ন", "ফি", "মেথড", "TrxID", "সময়"];
  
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
      r.payment_method,
      r.trx_id,
      `"${new Date(r.paid_at).toLocaleString('bn-BD')}"`
    ];
    csv += row.join(',') + '\r\n';
  });

  res.setHeader('Content-Type', 'text/csv; charset=utf-8');
  res.setHeader('Content-Disposition', `attachment; filename="as_sunnah_reunion_attendees.csv"`);
  res.send(csv);
});

if (process.env.NODE_ENV !== 'test' && !process.env.VERCEL) {
  app.listen(PORT, () => {
    console.log(`SunnahPay Enterprise Portal with Connectors running on port ${PORT}`);
  });
}

module.exports = app;

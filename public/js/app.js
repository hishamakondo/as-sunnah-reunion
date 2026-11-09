// As-Sunnah Dawah Reunion - Connected Live Real-time Portal Logic

let currentSession = null;
let currentMethod = 'bkash';
let adminAuthPin = 'sunnah2026';
let eventSource = null;

document.addEventListener('DOMContentLoaded', () => {
  loadConfig();
  setupEvents();
  initRealtimeStream();
  handleCountryChange();
});

// 1. Initial Config
async function loadConfig() {
  try {
    const res = await fetch('/api/config');
    const data = await res.json();

    const trackSelect = document.getElementById('formTrainingTrack');
    if (trackSelect && data.trainingTracks) {
      trackSelect.innerHTML = '<option value="" disabled selected>ধারা নির্বাচন করুন</option>' +
        data.trainingTracks.map(t => `<option value="${t}">${t}</option>`).join('');
    }

    const batchSelect = document.getElementById('formBatchNumber');
    if (batchSelect && data.batches) {
      batchSelect.innerHTML = '<option value="" disabled selected>ব্যাচ নির্বাচন করুন</option>' +
        data.batches.map(b => `<option value="${b}">${b}</option>`).join('');
    }

    updateStatsDisplay(data.totalConfirmed, data.totalFunds);
  } catch (err) {
    console.error("Config fetch error:", err);
  }
}

function updateStatsDisplay(count, funds) {
  const heroEl = document.getElementById('heroConfirmed');
  if (heroEl) heroEl.textContent = `${count || 0} জন`;

  const liveCountEl = document.getElementById('liveTotalCount');
  if (liveCountEl) liveCountEl.textContent = `${count || 0} জন`;

  const liveFundsEl = document.getElementById('liveTotalFunds');
  if (liveFundsEl) liveFundsEl.textContent = `৳ ${(funds || 0).toLocaleString('bn-BD')}`;
}

// 2. Setup Real-time SSE Stream (Live Database Updates)
function initRealtimeStream() {
  if (typeof EventSource === "undefined") return;

  try {
    eventSource = new EventSource('/api/realtime/stream');

    eventSource.addEventListener('INIT_STATE', (e) => {
      const data = JSON.parse(e.data);
      updateStatsDisplay(data.totalConfirmed, data.totalFunds);
      renderInitialFeed(data.latest);
    });

    eventSource.addEventListener('PAYMENT_CONFIRMED', (e) => {
      const data = JSON.parse(e.data);
      updateStatsDisplay(data.totalConfirmed, data.totalFunds);
      prependFeedItem(data.newAttendee);
    });

    eventSource.onerror = () => {
      // Reconnect automatically handled by browser EventSource
    };
  } catch (err) {
    console.error("SSE error:", err);
  }
}

function renderInitialFeed(list) {
  const tbody = document.getElementById('realtimeFeedBody');
  if (!tbody) return;
  tbody.innerHTML = '';
  if (!list || list.length === 0) return;

  list.forEach(item => {
    tbody.appendChild(createFeedRow(item));
  });
}

function prependFeedItem(item) {
  const tbody = document.getElementById('realtimeFeedBody');
  if (!tbody) return;

  const row = createFeedRow(item, true);
  tbody.insertBefore(row, tbody.firstChild);

  while (tbody.children.length > 10) {
    tbody.removeChild(tbody.lastChild);
  }
}

function createFeedRow(item, isNew = false) {
  const tr = document.createElement('tr');
  tr.className = `transition-all duration-700 ${isNew ? 'bg-emerald-50/80 animate-pulse' : 'hover:bg-slate-50'}`;
  
  const timeFormatted = item.paid_at ? new Date(item.paid_at).toLocaleTimeString('bn-BD', { hour: '2-digit', minute: '2-digit' }) : 'এখনই';

  tr.innerHTML = `
    <td class="py-2.5 font-bold font-mono text-sunnah-800">${item.reg_no}</td>
    <td class="py-2.5 font-semibold text-slate-800">${item.full_name}</td>
    <td class="py-2.5 text-slate-600">${item.training_track} <span class="text-slate-400">(${item.batch_number})</span></td>
    <td class="py-2.5 text-slate-600">${item.district}</td>
    <td class="py-2.5">
      <span class="inline-flex items-center px-2 py-0.5 rounded-full text-[10px] font-bold bg-emerald-100 text-emerald-800">
        পরিশোধিত ৳ ৩০০
      </span>
    </td>
    <td class="py-2.5 text-right font-mono text-slate-400 text-[11px]">${timeFormatted}</td>
  `;
  return tr;
}

// 3. Smart Phone Input & Anti-Bogus Validator
function handleCountryChange() {
  const country = document.getElementById('formCountryCode').value;
  const input = document.getElementById('formPhone');
  const helper = document.getElementById('phoneHelperText');

  if (country === '+880') {
    input.placeholder = "01XXXXXXXXX";
    helper.textContent = "বাংলাদেশি নম্বর: ১১ ডিজিট (যেমন: 01712-345678)।";
  } else if (country === '+966') {
    input.placeholder = "5XXXXXXXX";
    helper.textContent = "সৌদি আরবের মোবাইল নম্বর (৯ ডিজিট)।";
  } else if (country === '+971') {
    input.placeholder = "5XXXXXXXX";
    helper.textContent = "সংযুক্ত আরব আমিরাতের নম্বর (৯ ডিজিট)।";
  } else {
    input.placeholder = "ফোন নম্বর দিন";
    helper.textContent = "সঠিক আন্তর্জাতিক মোবাইল নম্বর দিন (৭-১৫ ডিজিট)।";
  }
  validatePhoneRealtime();
}

function validatePhoneRealtime() {
  const country = document.getElementById('formCountryCode').value;
  const raw = document.getElementById('formPhone').value.trim();
  const badge = document.getElementById('phoneStatusBadge');
  const clean = raw.replace(/[^0-9]/g, '');

  if (!raw) {
    badge.textContent = "দেশ নির্বাচন করে নম্বর দিন";
    badge.className = "text-[11px] font-semibold text-slate-400";
    return false;
  }

  if (country === '+880') {
    let bd = clean;
    if (bd.startsWith('880')) bd = bd.substring(3);
    const bdRegex = /^01[3-9]\d{8}$/;

    if (bdRegex.test(bd)) {
      badge.textContent = "✅ বৈধ বিডি নম্বর";
      badge.className = "text-[11px] font-bold text-emerald-600";
      return true;
    } else {
      badge.textContent = "❌ ভুল নম্বর (১১ ডিজিট, 013-019 আবশ্যক)";
      badge.className = "text-[11px] font-bold text-rose-500";
      return false;
    }
  } else {
    if (clean.length >= 7 && clean.length <= 15) {
      badge.textContent = "✅ বৈধ আন্তর্জাতিক নম্বর";
      badge.className = "text-[11px] font-bold text-emerald-600";
      return true;
    } else {
      badge.textContent = "❌ নম্বর অপর্যাপ্ত (৭-১৫ ডিজিট আবশ্যক)";
      badge.className = "text-[11px] font-bold text-rose-500";
      return false;
    }
  }
}

// 4. Form Submit & Initiate Session
function setupEvents() {
  const phoneInput = document.getElementById('formPhone');
  if (phoneInput) {
    phoneInput.addEventListener('input', validatePhoneRealtime);
  }

  const form = document.getElementById('regForm');
  if (form) {
    form.addEventListener('submit', handleInitiateRegistration);
  }

  const lookupForm = document.getElementById('lookupForm');
  if (lookupForm) {
    lookupForm.addEventListener('submit', handleLookup);
  }

  const pinForm = document.getElementById('adminPinForm');
  if (pinForm) {
    pinForm.addEventListener('submit', handleAdminAuth);
  }
}

async function handleInitiateRegistration(e) {
  e.preventDefault();

  if (!validatePhoneRealtime()) {
    Swal.fire({
      icon: 'warning',
      title: 'সঠিক নম্বর প্রয়োজন',
      text: 'দয়া করে কোনো উল্টাপাল্টা নম্বর না দিয়ে সঠিক মোবাইল নম্বর দিন।',
      confirmButtonColor: '#065f46'
    });
    return;
  }

  const fullName = document.getElementById('formFullName').value.trim();
  const countryCode = document.getElementById('formCountryCode').value;
  const phoneNumber = document.getElementById('formPhone').value.trim();
  const trainingTrack = document.getElementById('formTrainingTrack').value;
  const batchNumber = document.getElementById('formBatchNumber').value;
  const district = document.getElementById('formDistrict').value.trim();
  const occupation = document.getElementById('formOccupation').value.trim();
  const ahmadullahQuestion = document.getElementById('formAhmadullahQuestion').value.trim();

  const btn = document.getElementById('btnInitiatePayment');
  const origText = btn.innerHTML;
  btn.disabled = true;
  btn.innerHTML = `<span class="inline-block animate-spin mr-1">🔄</span> যাচাই হচ্ছে...`;

  try {
    const res = await fetch('/api/register/initiate', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        fullName,
        countryCode,
        phoneNumber,
        trainingTrack,
        batchNumber,
        district,
        occupation,
        ahmadullahQuestion
      })
    });

    const data = await res.json();
    btn.disabled = false;
    btn.innerHTML = origText;

    if (!res.ok) {
      if (data.isAlreadyRegistered) {
        Swal.fire({
          icon: 'info',
          title: 'ইতিমধ্যে নিবন্ধিত!',
          text: data.message,
          showCancelButton: true,
          confirmButtonText: 'প্রবেশপত্র দেখুন',
          cancelButtonText: 'ঠিক আছে',
          confirmButtonColor: '#065f46'
        }).then((result) => {
          if (result.isConfirmed) {
            fetchAndShowAdmitCard(data.regNo);
          }
        });
        return;
      }

      Swal.fire({ icon: 'warning', title: 'ত্রুটি', text: data.message, confirmButtonColor: '#065f46' });
      return;
    }

    currentSession = data;
    activateGatewayWithSession(data);

  } catch (err) {
    btn.disabled = false;
    btn.innerHTML = origText;
    Swal.fire({ icon: 'error', title: 'সার্ভার ত্রুটি', text: 'সার্ভারে সংযোগ সম্ভব হয়নি।' });
  }
}

// 5. In-House Gateway Controller
function activateGatewayWithSession(session) {
  document.getElementById('gatewayLockedNotice').classList.add('hidden');
  document.getElementById('gwStep1').classList.remove('hidden');
  document.getElementById('gwStep2').classList.add('hidden');
  document.getElementById('gwStep3').classList.add('hidden');
  document.getElementById('mockSmsAlert').classList.add('hidden');

  document.getElementById('gwWalletInput').value = session.summary.phone;
  document.getElementById('gatewayStepIndicator').textContent = "ধাপ ১: নম্বর নিশ্চিত করুন";

  const gwCard = document.getElementById('gatewayCard');
  gwCard.classList.add('ring-4', 'ring-emerald-500/40');
  setTimeout(() => gwCard.classList.remove('ring-4', 'ring-emerald-500/40'), 1200);

  if (window.innerWidth < 1024) {
    gwCard.scrollIntoView({ behavior: 'smooth' });
  }
}

function setGatewayMethod(method) {
  currentMethod = method;
  const tabB = document.getElementById('tabBkash');
  const tabN = document.getElementById('tabNagad');
  const tabC = document.getElementById('tabCard');
  const topBar = document.getElementById('gatewayTopBar');
  const title = document.getElementById('gatewayTitle');
  const walletLabel = document.getElementById('gwWalletLabel');

  [tabB, tabN, tabC].forEach(t => t.className = "p-2.5 border-2 rounded-2xl text-center text-xs font-black transition border-slate-200 text-slate-500");

  if (method === 'bkash') {
    tabB.className = "p-2.5 border-2 rounded-2xl text-center text-xs font-black transition border-pink-600 bg-pink-50 text-[#e2136e]";
    topBar.className = "p-5 bg-[#e2136e] text-white flex items-center justify-between transition-colors";
    title.textContent = "bKash Payment Gateway";
    walletLabel.textContent = "আপনার বিকাশ নম্বর:";
  } else if (method === 'nagad') {
    tabN.className = "p-2.5 border-2 rounded-2xl text-center text-xs font-black transition border-orange-500 bg-orange-50 text-[#f7941d]";
    topBar.className = "p-5 bg-[#f7941d] text-white flex items-center justify-between transition-colors";
    title.textContent = "Nagad Payment Gateway";
    walletLabel.textContent = "আপনার নগদ নম্বর:";
  } else {
    tabC.className = "p-2.5 border-2 rounded-2xl text-center text-xs font-black transition border-blue-600 bg-blue-50 text-blue-700";
    topBar.className = "p-5 bg-blue-700 text-white flex items-center justify-between transition-colors";
    title.textContent = "Visa / MasterCard / Banking";
    walletLabel.textContent = "কার্ড নম্বর বা মোবাইল নম্বর:";
  }
}

async function gwSubmitWallet() {
  const walletNo = document.getElementById('gwWalletInput').value.trim();
  if (!walletNo || walletNo.length < 7) {
    Swal.fire({ icon: 'warning', title: 'নম্বর প্রয়োজন', text: 'অনুগ্রহ করে সঠিক নম্বর দিন।' });
    return;
  }

  try {
    const res = await fetch('/api/gateway/send-otp', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ sessionId: currentSession.sessionId })
    });
    const data = await res.json();

    if (!res.ok) {
      Swal.fire({ icon: 'error', title: 'ত্রুটি', text: data.message });
      return;
    }

    document.getElementById('gwStep1').classList.add('hidden');
    document.getElementById('gwStep2').classList.remove('hidden');
    document.getElementById('gatewayStepIndicator').textContent = "ধাপ ২: ওটিপি কোড দিন";

    const smsBox = document.getElementById('mockSmsAlert');
    document.getElementById('mockSmsCode').textContent = data.otp;
    smsBox.classList.remove('hidden');

    document.getElementById('gwOtpInput').focus();
  } catch (e) {
    console.error(e);
  }
}

function autoFillOtp() {
  const code = document.getElementById('mockSmsCode').textContent;
  document.getElementById('gwOtpInput').value = code;
}

function gwBackToStep1() {
  document.getElementById('gwStep2').classList.add('hidden');
  document.getElementById('gwStep1').classList.remove('hidden');
  document.getElementById('mockSmsAlert').classList.add('hidden');
  document.getElementById('gatewayStepIndicator').textContent = "ধাপ ১: নম্বর দিন";
}

function gwSubmitOtp() {
  const otp = document.getElementById('gwOtpInput').value.trim();
  if (!otp || otp.length < 4) {
    Swal.fire({ icon: 'warning', title: 'ওটিপি প্রয়োজন', text: 'অনুগ্রহ করে ওটিপি কোডটি লিখুন।' });
    return;
  }

  document.getElementById('gwStep2').classList.add('hidden');
  document.getElementById('mockSmsAlert').classList.add('hidden');
  document.getElementById('gwStep3').classList.remove('hidden');
  document.getElementById('gatewayStepIndicator').textContent = "ধাপ ৩: পিন দিন";
  document.getElementById('gwPinInput').value = "1234";
  document.getElementById('gwPinInput').focus();
}

function gwBackToStep2() {
  document.getElementById('gwStep3').classList.add('hidden');
  document.getElementById('gwStep2').classList.remove('hidden');
  document.getElementById('mockSmsAlert').classList.remove('hidden');
  document.getElementById('gatewayStepIndicator').textContent = "ধাপ ২: ওটিপি দিন";
}

async function gwSubmitFinalPayment() {
  const pin = document.getElementById('gwPinInput').value.trim();
  const otp = document.getElementById('gwOtpInput').value.trim();
  const wallet = document.getElementById('gwWalletInput').value.trim();

  if (!pin || pin.length < 4) {
    Swal.fire({ icon: 'warning', title: 'পিন দিন', text: 'অনুগ্রহ করে ৪ বা ৫ ডিজিটের পিন দিন।' });
    return;
  }

  const payBtn = document.getElementById('btnGwFinalPay');
  const origText = payBtn.innerHTML;
  payBtn.disabled = true;
  payBtn.innerHTML = `<span class="inline-block animate-spin mr-1">🔄</span> যাচাই হচ্ছে...`;

  try {
    const res = await fetch('/api/gateway/process-payment', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        sessionId: currentSession.sessionId,
        paymentMethod: currentMethod,
        walletNumber: wallet,
        otp,
        pin
      })
    });

    const data = await res.json();
    payBtn.disabled = false;
    payBtn.innerHTML = origText;

    if (!res.ok) {
      Swal.fire({ icon: 'error', title: 'পেমেন্ট ব্যর্থ', text: data.message, confirmButtonColor: '#065f46' });
      return;
    }

    // Success!
    document.getElementById('gwStep3').classList.add('hidden');
    document.getElementById('gatewayLockedNotice').classList.remove('hidden');
    document.getElementById('gatewayStepIndicator').textContent = "পেমেন্ট সম্পন্ন";
    document.getElementById('regForm').reset();
    document.getElementById('phoneStatusBadge').textContent = "দেশ নির্বাচন করে নম্বর দিন";
    document.getElementById('phoneStatusBadge').className = "text-[11px] font-semibold text-slate-400";
    currentSession = null;

    Swal.fire({
      icon: 'success',
      title: 'নিবন্ধন ও পেমেন্ট সফল!',
      text: `আলহামদুলিল্লাহ! আপনার ৳ ৩০০ ফি পরিশোধিত হয়েছে এবং গুগল শিটে স্বয়ংক্রিয়ভাবে সিঙ্ক হয়েছে। রোল: ${data.registration.reg_no}`,
      confirmButtonText: 'ডিজিটাল প্রবেশপত্র দেখুন',
      confirmButtonColor: '#065f46'
    }).then(() => {
      displayAdmitCard(data.registration);
    });

  } catch (err) {
    payBtn.disabled = false;
    payBtn.innerHTML = origText;
    Swal.fire({ icon: 'error', title: 'সার্ভার ত্রুটি', text: 'পেমেন্ট সম্পন্ন করা যায়নি।' });
  }
}

// 6. Display Admit Card
function displayAdmitCard(reg) {
  const cardSection = document.getElementById('admitCardSection');
  document.getElementById('admitRollNo').textContent = reg.reg_no;
  document.getElementById('admitName').textContent = reg.full_name;
  document.getElementById('admitTrack').textContent = reg.training_track;
  document.getElementById('admitBatch').textContent = reg.batch_number;
  document.getElementById('admitDistrict').textContent = reg.district;
  document.getElementById('admitPhone').textContent = reg.display_phone || reg.phone;
  document.getElementById('admitMethod').textContent = reg.payment_method;
  document.getElementById('admitTrxId').textContent = reg.trx_id;

  const qrBox = document.getElementById('admitQrCode');
  qrBox.innerHTML = '';
  new QRCode(qrBox, {
    text: `${window.location.origin}/verify.html?reg=${encodeURIComponent(reg.reg_no)}`,
    width: 100,
    height: 100,
    colorDark: "#064e3b",
    colorLight: "#ffffff",
    correctLevel: QRCode.CorrectLevel.H
  });

  cardSection.classList.remove('hidden');
  cardSection.scrollIntoView({ behavior: 'smooth' });
  lucide.createIcons();
}

async function fetchAndShowAdmitCard(regNo) {
  try {
    const res = await fetch(`/api/ticket/${encodeURIComponent(regNo)}`);
    const data = await res.json();
    if (data.success) {
      displayAdmitCard(data.registration);
    }
  } catch (e) {
    console.error(e);
  }
}

// 7. Lookup
function openLookupModal() {
  document.getElementById('lookupModal').classList.remove('hidden');
  document.getElementById('lookupModal').classList.add('flex');
}

function closeLookupModal() {
  document.getElementById('lookupModal').classList.add('hidden');
  document.getElementById('lookupModal').classList.remove('flex');
}

async function handleLookup(e) {
  e.preventDefault();
  const query = document.getElementById('lookupInput').value.trim();
  if (!query) return;

  const btn = document.getElementById('btnLookup');
  btn.disabled = true;
  btn.textContent = "অনুসন্ধান হচ্ছে...";

  try {
    const res = await fetch(`/api/ticket/${encodeURIComponent(query)}`);
    const data = await res.json();
    btn.disabled = false;
    btn.textContent = "প্রবেশপত্র বের করুন";

    if (!res.ok) {
      Swal.fire({ icon: 'warning', title: 'পাওয়া যায়নি', text: data.message, confirmButtonColor: '#065f46' });
      return;
    }

    closeLookupModal();
    displayAdmitCard(data.registration);
  } catch (e) {
    btn.disabled = false;
    btn.textContent = "প্রবেশপত্র বের করুন";
    Swal.fire({ icon: 'error', title: 'ত্রুটি', text: 'সার্ভারে সংযোগ সম্ভব হয়নি।' });
  }
}

// 8. Admin Modal & Connectors Actions
function openAdminModal() {
  document.getElementById('adminModal').classList.remove('hidden');
  document.getElementById('adminModal').classList.add('flex');
}

function closeAdminModal() {
  document.getElementById('adminModal').classList.add('hidden');
  document.getElementById('adminModal').classList.remove('flex');
}

async function handleAdminAuth(e) {
  e.preventDefault();
  const pin = document.getElementById('adminPin').value.trim();

  try {
    const res = await fetch('/api/admin/auth', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ pin })
    });

    if (!res.ok) {
      Swal.fire({ icon: 'error', title: 'ভুল পিন!', text: 'সঠিক অ্যাডমিন পিন দিন।' });
      return;
    }

    adminAuthPin = pin;
    loadAdminData();
  } catch (e) {
    console.error(e);
  }
}

async function loadAdminData() {
  try {
    const res = await fetch('/api/admin/data', {
      headers: { 'Authorization': `Bearer ${adminAuthPin}` }
    });
    const data = await res.json();

    document.getElementById('adminLoginView').classList.add('hidden');
    document.getElementById('adminDataView').classList.remove('hidden');
    document.getElementById('adminCsvDownloadBtn').href = `/api/admin/export-csv?pin=${encodeURIComponent(adminAuthPin)}`;

    if (data.connectors && data.connectors.webhook) {
      document.getElementById('adminWebhookInput').value = data.connectors.webhook.url || '';
    }

    const tbody = document.getElementById('adminTableBody');
    tbody.innerHTML = '';
    data.registrations.forEach(r => {
      const tr = document.createElement('tr');
      tr.className = "hover:bg-slate-50";
      tr.innerHTML = `
        <td class="p-2.5 font-bold font-mono text-sunnah-800">${r.reg_no}</td>
        <td class="p-2.5">
          <div class="font-bold text-slate-800">${r.full_name}</div>
          <div class="text-[10px] text-slate-500 font-mono">${r.display_phone || r.phone}</div>
        </td>
        <td class="p-2.5 text-[11px]">${r.training_track}</td>
        <td class="p-2.5 font-bold text-emerald-800 text-[11px]">৳ ${r.amount_paid}</td>
        <td class="p-2.5 font-mono text-[10px] text-slate-600">${r.trx_id}</td>
      `;
      tbody.appendChild(tr);
    });

    lucide.createIcons();
  } catch (err) {
    console.error(err);
  }
}

// Admin Action: Full Google Sheets Sync
async function triggerGoogleSheetsFullSync() {
  const btn = document.getElementById('btnForceSync');
  const orig = btn.innerHTML;
  btn.disabled = true;
  btn.innerHTML = `<span class="inline-block animate-spin mr-1">🔄</span> সিঙ্ক হচ্ছে...`;

  try {
    const res = await fetch('/api/connectors/sync-google-sheets', {
      method: 'POST',
      headers: { 'Authorization': `Bearer ${adminAuthPin}` }
    });
    const data = await res.json();
    btn.disabled = false;
    btn.innerHTML = orig;

    if (res.ok) {
      Swal.fire({
        icon: 'success',
        title: 'গুগল শিট সম্পূর্ণ সিঙ্ক হয়েছে!',
        html: `মোট <strong>${data.result.total}</strong> টি নিশ্চিত আবেদন সফলভাবে গুগল শিটে ব্যাকআপ করা হয়েছে।<br><br><a href="${data.result.sheetUrl}" target="_blank" class="text-emerald-700 underline font-bold">গুগল শিট ওপেন করুন &rarr;</a>`,
        confirmButtonColor: '#065f46'
      });
    }
  } catch (err) {
    btn.disabled = false;
    btn.innerHTML = orig;
    Swal.fire({ icon: 'error', title: 'ত্রুটি', text: 'গুগল শিট সিঙ্ক করা যায়নি।' });
  }
}

// Admin Action: Save Webhook URL
async function saveWebhookUrl() {
  const webhookUrl = document.getElementById('adminWebhookInput').value.trim();

  try {
    const res = await fetch('/api/connectors/save-webhook', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Authorization': `Bearer ${adminAuthPin}`
      },
      body: JSON.stringify({ webhookUrl })
    });

    if (res.ok) {
      Swal.fire({ icon: 'success', title: 'সংরক্ষিত!', text: 'আউটগোয়িং ওয়েবহুক ইউআরএল সফলভাবে হালনাগাদ হয়েছে।' });
    }
  } catch (e) {
    console.error(e);
  }
}

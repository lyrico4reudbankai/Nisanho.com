// Real-time notifications and chat for Nisanho Logistics (Socket.IO)
function initNisanhoRealtime() {
  if (!window.io || window.__nisanhoRealtimeInit) return;
  window.__nisanhoRealtimeInit = true;
  const meta = document.querySelector('meta[name="csrf-token"]');
  const csrf = meta ? meta.content : '';
  const role = (document.body && document.body.dataset && document.body.dataset.authRole) || '';
  const isAdmin = role === 'admin';
  const isCustomer = role === 'customer';

  let socket;
  try {
    socket = io({
      transports: ['websocket', 'polling'],
      timeout: 20000,
      withCredentials: true,
      auth: {
        csrf_token: csrf,
      },
      reconnectionAttempts: Infinity,
      reconnectionDelay: 1000,
      reconnectionDelayMax: 5000,
      reconnectionDelayGrowth: 2,
      randomizationFactor: 0.5
    });
  } catch (e) {
    return;
  }
  window.__nisanhoSocket = socket;

  function setConnectionStatus(state) {
    let el = document.getElementById('realtime-connection-status');
    if (!el) {
      el = document.createElement('div');
      el.id = 'realtime-connection-status';
      el.setAttribute('role', 'status');
      el.className = 'fixed bottom-4 left-1/2 -translate-x-1/2 z-[60] px-4 py-2 rounded-lg text-sm font-semibold shadow-2xl hidden';
      document.body.appendChild(el);
    }
    if (state === 'connected') {
      el.classList.add('hidden');
      return;
    }
    el.classList.remove('hidden');
    el.className = 'fixed bottom-4 left-1/2 -translate-x-1/2 z-[60] px-4 py-2 rounded-lg text-sm font-semibold shadow-2xl ' +
      (state === 'reconnecting' ? 'bg-amber-600 text-white' : 'bg-red-600 text-white');
    el.textContent = state === 'reconnecting'
      ? 'Reconnecting to live updates…'
      : 'Live updates unavailable. Showing latest saved data.';
  }

  async function softRefreshCustomerOrders() {
    if (!isCustomer) return;
    try {
      const r = await fetch('/customer/dashboard', { headers: { 'Accept': 'text/html' }, credentials: 'same-origin' });
      if (!r.ok) return;
      const doc = new DOMParser().parseFromString(await r.text(), 'text/html');
      const freshBody = doc.getElementById('customer-orders-tbody');
      const body = document.getElementById('customer-orders-tbody');
      if (freshBody && body && freshBody.innerHTML !== body.innerHTML) body.innerHTML = freshBody.innerHTML;
    } catch (e) {}
  }

  let adminNotifUnreadCount = 0;
  let customerNotifUnreadCount = 0;

  // Duplicate-event protection across tabs/reconnects.
  const seenEventIds = new Set();
  function isSeen(id) {
    if (!id) return false;
    if (seenEventIds.has(id)) return true;
    seenEventIds.add(id);
    // Keep the set bounded so it doesn't grow unboundedly in long sessions.
    if (seenEventIds.size > 500) {
      const first = seenEventIds.values().next().value;
      if (first !== undefined) seenEventIds.delete(first);
    }
    return false;
  }

  async function loadCustomerNotifications() {
    try {
      const r = await fetch('/api/customer/notifications', { headers: { 'Accept': 'application/json' } });
      const d = await r.json();
      if (!d || !d.ok) return;
      renderCustomerNotifications(d.notifications || []);
      updateCustomerBadge(d.notifications ? d.notifications.filter(n => !n.is_read).length : 0);
    } catch (e) {}
  }

  function renderCustomerNotifications(notifications) {
    const list = document.getElementById('customer-notification-list');
    if (!list) return;
    if (!notifications || notifications.length === 0) {
      list.innerHTML = '<div class="px-4 py-4 text-center text-sm text-slate-500">No notifications</div>';
      return;
    }
    list.innerHTML = notifications.map(n => {
      const isUnread = !n.is_read;
      const date = n.created_at ? new Date(n.created_at).toLocaleString() : '';
      const preview = (n.notification_content || '').length > 80 ? (n.notification_content || '').substring(0, 80) + '…' : (n.notification_content || '');
      const typeLabel = getNotificationTypeLabel(n.notification_type);
      return `
        <div class="notification-item p-3 ${isUnread ? 'bg-slate-800/40 border-l-2 border-l-cyan-400' : 'bg-slate-900/30'} border-b border-slate-700/30 last:border-b-0 cursor-pointer hover:bg-slate-800/20 transition-colors" onclick="openCustomerNotification(${n.id})">
          <div class="flex justify-between items-start gap-2">
            <div class="flex-1 min-w-0">
              <div class="flex items-baseline gap-2">
                <div class="text-sm font-semibold text-slate-100 truncate">${typeLabel}</div>
                <div class="text-[10px] text-slate-500">${date}</div>
              </div>
              <div class="text-sm text-slate-400 mt-1 truncate">${escapeHtml(preview)}</div>
            </div>
            ${isUnread ? '<div class="w-2 h-2 rounded-full bg-orange-500 flex-shrink-0"></div>' : ''}
          </div>
        </div>
      `;
    }).join('');
  }

  function getNotificationTypeLabel(type) {
    switch (type) {
      case 'order_approved': return '<i class="fa-solid fa-check-circle text-emerald-400 mr-1"></i>Order Approved';
      case 'order_rejected': return '<i class="fa-solid fa-xmark-circle text-rose-400 mr-1"></i>Order Rejected';
      case 'new_message': return '<i class="fa-solid fa-comment text-cyan-400 mr-1"></i>New Message';
      default: return '<i class="fa-solid fa-bell text-orange-400 mr-1"></i>Notification';
    }
  }

  function updateCustomerBadge(count) {
    const badge = document.getElementById('customer-notification-badge');
    if (!badge) return;
    if (count > 0) {
      badge.textContent = count;
      badge.classList.remove('hidden');
    } else {
      badge.classList.add('hidden');
    }
  }

  // Prepend a notification to the customer dropdown list (if present) so the
  // user sees it immediately without opening/reopening the dropdown.
  function prependCustomerNotification(data) {
    const list = document.getElementById('customer-notification-list');
    if (!list || !data) return;
    const id = data.id || data.notification_id || data.message_id || data.order_id;
    if (isSeen('cust-notif-' + id)) return;
    const isUnread = true;
    const date = new Date().toLocaleString();
    const preview = (data.content || data.notification_content || 'New notification').length > 80
      ? (data.content || data.notification_content || 'New notification').substring(0, 80) + '…'
      : (data.content || data.notification_content || 'New notification');
    const typeLabel = getNotificationTypeLabel(data.notification_type || data.type || 'new_message');
    const item = document.createElement('div');
    item.className = 'notification-item p-3 bg-slate-800/40 border-l-2 border-l-cyan-400 border-b border-slate-700/30 cursor-pointer hover:bg-slate-800/20 transition-colors';
    item.onclick = () => { if (window.openCustomerNotification) window.openCustomerNotification(data.id || id); };
    item.innerHTML =
      '<div class="flex justify-between items-start gap-2">' +
      '<div class="flex-1 min-w-0">' +
      '<div class="flex items-baseline gap-2">' +
      '<div class="text-sm font-semibold text-slate-100 truncate">' + escapeHtml(typeLabel) + '</div>' +
      '<div class="text-[10px] text-slate-500">' + escapeHtml(date) + '</div>' +
      '</div>' +
      '<div class="text-sm text-slate-400 mt-1 truncate">' + escapeHtml(preview) + '</div>' +
      '</div>' +
      '<div class="w-2 h-2 rounded-full bg-orange-500 flex-shrink-0"></div>' +
      '</div>';
    const empty = list.querySelector('.text-center');
    if (empty) empty.remove();
    list.prepend(item);
    updateCustomerBadge(customerNotifUnreadCount + 1);
  }

  // Prepend a notification to the admin dropdown list (if present).
  function prependAdminNotification(data) {
    const list = document.getElementById('notification-list');
    if (!list || !data) return;
    const id = data.id || data.notification_id || data.message_id || data.order_id;
    if (isSeen('admin-notif-' + id)) return;
    const customerName = data.customer_name || 'Customer';
    const date = new Date().toLocaleString();
    const preview = (data.content || data.notification_content || 'New notification').length > 60
      ? (data.content || data.notification_content || 'New notification').substring(0, 60) + '…'
      : (data.content || data.notification_content || 'New notification');
    const item = document.createElement('div');
    item.className = 'notification-item p-3 bg-slate-800/40 border-l-2 border-l-cyan-400 border-b border-slate-700/30 cursor-pointer hover:bg-slate-800/20 transition-colors';
    item.onclick = () => { if (typeof openNotification === 'function') openNotification(data.id || id, data.conversation_id); };
    item.innerHTML =
      '<div class="flex justify-between items-start gap-2">' +
      '<div class="flex-1 min-w-0">' +
      '<div class="flex items-baseline gap-2">' +
      '<div class="text-sm font-semibold text-slate-100 truncate">' + escapeHtml(customerName) + '</div>' +
      '<div class="text-[10px] text-slate-500">' + escapeHtml(date) + '</div>' +
      '</div>' +
      '<div class="text-sm text-slate-400 mt-1 truncate">' + escapeHtml(preview) + '</div>' +
      '</div>' +
      '<div class="w-2 h-2 rounded-full bg-orange-500 flex-shrink-0"></div>' +
      '</div>';
    const empty = list.querySelector('.text-center');
    if (empty) empty.remove();
    list.prepend(item);
    const badge = document.getElementById('notification-badge');
    const current = badge && !badge.classList.contains('hidden') ? parseInt(badge.textContent, 10) || 0 : 0;
    if (badge) { badge.textContent = current + 1; badge.classList.remove('hidden'); }
    adminNotifUnreadCount = current + 1;
  }

  window.openCustomerNotification = async function(notificationId) {
    const meta = document.querySelector('meta[name="csrf-token"]');
    const csrf = meta ? meta.content : '';
    try {
      await fetch('/api/customer/notifications/' + notificationId + '/read', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf, 'Accept': 'application/json' }
      });
      loadCustomerNotifications();
    } catch (e) {}
  };

  function playNotificationSound() {
    try {
      const AudioContext = window.AudioContext || window.webkitAudioContext;
      if (AudioContext) {
        const ctx = new AudioContext();
        const osc = ctx.createOscillator();
        const gain = ctx.createGain();
        osc.connect(gain);
        gain.connect(ctx.destination);
        osc.type = 'sine';
        osc.frequency.setValueAtTime(800, ctx.currentTime);
        osc.frequency.exponentialRampToValueAtTime(1200, ctx.currentTime + 0.1);
        gain.gain.setValueAtTime(0.1, ctx.currentTime);
        gain.gain.exponentialRampToValueAtTime(0.01, ctx.currentTime + 0.2);
        osc.start();
        osc.stop(ctx.currentTime + 0.2);
      }
    } catch (e) {}
  }

  function toast(msg, kind) {
    let wrap = document.getElementById('toast-container');
    if (!wrap) {
      wrap = document.createElement('div');
      wrap.id = 'toast-container';
      wrap.className = 'fixed top-4 right-4 z-[9999] space-y-2 max-w-sm';
      document.body.appendChild(wrap);
    }
    const el = document.createElement('div');
    el.className = 'px-4 py-3 rounded-lg border shadow-lg text-sm backdrop-blur ' + (kind === 'success' ? 'bg-emerald-900/80 border-emerald-400/40 text-emerald-50' : kind === 'error' ? 'bg-rose-900/80 border-rose-400/40 text-rose-50' : 'bg-slate-900/90 border-cyan-400/30 text-slate-50');
    el.textContent = msg;
    wrap.appendChild(el);
    setTimeout(() => { el.remove(); }, 5000);
  }

  function escapeHtml(s) {
    return String(s || '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  }

  // -----------------------------------------------------------------------
  // JavaScript error tracking (bounded, no PII)
  // -----------------------------------------------------------------------
  const jsErrors = [];
  const MAX_JS_ERRORS = 50;

  function recordJsError(type, message, source, lineno, colno) {
    const entry = {
      ts: Date.now(),
      type,
      message: String(message || '').slice(0, 300),
      source: String(source || '').slice(0, 200),
      line: lineno || 0,
      col: colno || 0,
    };
    jsErrors.push(entry);
    if (jsErrors.length > MAX_JS_ERRORS) jsErrors.shift();
    // Log to server-side error log via beacon (best-effort, no credentials)
    try {
      navigator.sendBeacon('/api/reliability/js-error', JSON.stringify({
        cid: window.__nisanhoCorrelationId || '',
        type: entry.type,
        message: entry.message,
      }));
    } catch (e) {}
  }

  window.addEventListener('error', (evt) => {
    recordJsError('js_error', evt.message, evt.filename, evt.lineno, evt.colno);
  });

  window.addEventListener('unhandledrejection', (evt) => {
    recordJsError('unhandled_promise_rejection', String(evt.reason || evt.reason && evt.reason.message || ''), '', 0, 0);
  });

  // -----------------------------------------------------------------------
  // Socket.IO health state
  // -----------------------------------------------------------------------
  window.__nisanhoSocketHealth = {
    connected: false,
    reconnects: 0,
    lastConnectTs: 0,
    lastDisconnectTs: 0,
    authOk: false,
    authFailed: false,
    jsErrorCount: () => jsErrors.length,
  };

  const origSetConnectionStatus = setConnectionStatus;
  setConnectionStatus = function(state) {
    if (typeof origSetConnectionStatus === 'function') origSetConnectionStatus(state);
    window.__nisanhoSocketHealth.connected = (state === 'connected');
    if (state === 'connected') {
      window.__nisanhoSocketHealth.lastConnectTs = Date.now();
      window.__nisanhoSocketHealth.authOk = true;
      window.__nisanhoSocketHealth.authFailed = false;
    } else if (state === 'reconnecting') {
      window.__nisanhoSocketHealth.reconnects += 1;
      window.__nisanhoSocketHealth.lastDisconnectTs = Date.now();
    } else if (state === 'offline') {
      window.__nisanhoSocketHealth.connected = false;
      window.__nisanhoSocketHealth.authFailed = true;
    }
  };

  const _socketOn = socket.on.bind(socket);
  socket.on = function(event, handler) {
    if (event === 'auth_ok') {
      const wrapped = (data) => {
        window.__nisanhoSocketHealth.authOk = true;
        window.__nisanhoSocketHealth.authFailed = false;
        return handler(data);
      };
      return _socketOn(event, wrapped);
    }
    if (event === 'auth_failed') {
      const wrapped = (data) => {
        window.__nisanhoSocketHealth.authFailed = true;
        return handler(data);
      };
      return _socketOn(event, wrapped);
    }
    return _socketOn(event, handler);
  };

  function getActiveMessageBox() {
    const history = document.getElementById('messages-history-container');
    const historyView = document.getElementById('messages-history-view');
    if (history && history.dataset.conversationId && Number(history.dataset.conversationId) > 0 &&
        (!historyView || historyView.offsetParent !== null)) {
      return history;
    }
    const chat = document.getElementById('chat-messages');
    if (chat) return chat;
    return document.getElementById('live-chat-messages');
  }

  function appendChatMessage(msg, mineRole, box) {
    box = box || getActiveMessageBox();
    if (!box) return;
    const empty = document.getElementById('chat-empty');
    if (empty) empty.remove();
    if (box.querySelector('[data-message-id="' + msg.id + '"]')) return;
    const mine = msg.sender_role === mineRole;
    const who = mine ? (mineRole === 'admin' ? 'You (Admin)' : 'You') : (msg.sender_role === 'admin' ? 'Nisanho Admin' : (msg.sender_name || 'Customer'));
    const wrap = document.createElement('div');
    wrap.className = 'flex ' + (mine ? 'justify-end' : 'justify-start');
    wrap.dataset.messageId = msg.id;
    wrap.innerHTML = '<div class="max-w-[80%] rounded-xl px-4 py-2 border ' + (mine ? 'bg-cyan-600/20 border-cyan-400/30 text-cyan-50' : 'bg-slate-800/60 border-slate-600/40 text-slate-100') + '">' +
      '<div class="text-[11px] uppercase tracking-wide opacity-70 mb-1">' + escapeHtml(who) + '</div>' +
      '<div class="whitespace-pre-wrap break-words text-sm">' + escapeHtml(msg.body) + '</div>' +
      '<div class="text-[10px] opacity-60 mt-1">' + escapeHtml(msg.created_at || '') + '</div></div>';
    box.appendChild(wrap);
    box.scrollTop = box.scrollHeight;
  }

  async function refreshUnread() {
    try {
      if (isAdmin) {
        // Chat unread badge
        const r1 = await fetch('/api/chat/admin/unread-count', { headers: { 'Accept': 'application/json' } });
        const d1 = await r1.json();
        if (d1 && d1.ok) {
          const b = document.getElementById('admin-chat-badge');
          if (b) { b.textContent = d1.count; b.classList.toggle('hidden', !d1.count); }
        }
        // Notification unread count + bell badge
        const r2 = await fetch('/api/admin/notifications/unread-count', { headers: { 'Accept': 'application/json' } });
        const d2 = await r2.json();
        if (d2 && d2.ok) {
          adminNotifUnreadCount = d2.count;
          const badge = document.getElementById('notification-badge');
          if (badge) { badge.textContent = d2.count; badge.classList.toggle('hidden', !d2.count); }
        }
      } else if (isCustomer) {
        const r = await fetch('/api/chat/customer/unread-count', { headers: { 'Accept': 'application/json' } });
        const d = await r.json();
        if (d && d.ok) {
          const b = document.getElementById('customer-chat-badge');
          if (b) { b.textContent = d.count; b.classList.toggle('hidden', !d.count); }
        }
        // Customer notification unread count
        const r2 = await fetch('/api/customer/notifications/unread-count', { headers: { 'Accept': 'application/json' } });
        const d2 = await r2.json();
        if (d2 && d2.ok) {
          customerNotifUnreadCount = d2.count;
          const badge = document.getElementById('customer-notification-badge');
          if (badge) { badge.textContent = d2.count; badge.classList.toggle('hidden', !d2.count); }
        }
      }
    } catch (e) {}
  }

  // Customer notification dropdown logic
  function initCustomerNotificationDropdown() {
    const bell = document.getElementById('customer-notification-bell');
    const dropdown = document.getElementById('customer-notification-dropdown');
    const badge = document.getElementById('customer-notification-badge');
    const list = document.getElementById('customer-notification-list');
    const markAllBtn = document.getElementById('customer-mark-all-read');
    let dropdownOpen = false;

    if (!bell || !dropdown) return;

    bell.addEventListener('click', (e) => {
      e.stopPropagation();
      dropdownOpen = !dropdownOpen;
      dropdown.classList.toggle('hidden', !dropdownOpen);
      if (dropdownOpen) {
        loadCustomerNotifications();
      }
    });

    document.addEventListener('click', (e) => {
      if (dropdownOpen && !dropdown.contains(e.target) && !bell.contains(e.target)) {
        dropdown.classList.add('hidden');
        dropdownOpen = false;
      }
    });

    if (markAllBtn) {
      markAllBtn.addEventListener('click', async (e) => {
        e.stopPropagation();
        const meta = document.querySelector('meta[name="csrf-token"]');
        const csrf = meta ? meta.content : '';
        try {
          const r = await fetch('/api/customer/notifications/read-all', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf, 'Accept': 'application/json' }
          });
          const d = await r.json();
          if (d && d.ok) {
            loadCustomerNotifications();
          }
        } catch (e) {}
      });
    };
  }

  socket.on('connect', () => {
    setConnectionStatus('connected');
  });

  socket.on('auth_ok', (data) => {
    if (data && data.role === 'admin') {
      socket.emit('join_chat', {});
    }
    // join specific chat room if on chat page
    const cbox = document.getElementById('chat-messages');
    if (cbox && cbox.dataset.conversationId) socket.emit('join_chat', { conversation_id: Number(cbox.dataset.conversationId) });
    const aform = document.getElementById('admin-chat-form');
    if (aform && aform.dataset.conversationId) socket.emit('join_chat', { conversation_id: Number(aform.dataset.conversationId) });
    lastMsgId = 0;
    syncChatHistory(false);
    startSyncTimer();
  });

  socket.on('auth_failed', (data) => {
    setConnectionStatus('offline');
    toast((data && data.error) || 'Session expired. Please reload and sign in again.', 'error');
  });

  socket.on('disconnect', (reason) => {
    // io client disconnect is intentional; otherwise the manager auto-reconnects.
    setConnectionStatus(reason === 'io client disconnect' ? 'offline' : 'reconnecting');
  });

  socket.on('connect_error', () => setConnectionStatus('reconnecting'));

  socket.on('reconnect', async () => {
    // Catch up on anything missed while disconnected (e.g. Render spin-down).
    lastMsgId = 0;
    setConnectionStatus('connected');
    // Re-authenticate/re-join rooms on reconnect.
    socket.emit('join_chat', {});
    const cbox = document.getElementById('chat-messages');
    if (cbox && cbox.dataset.conversationId) socket.emit('join_chat', { conversation_id: Number(cbox.dataset.conversationId) });
    const aform = document.getElementById('admin-chat-form');
    if (aform && aform.dataset.conversationId) socket.emit('join_chat', { conversation_id: Number(aform.dataset.conversationId) });
    lastMsgId = 0;
    reconcileAll();
    // Fetch missed notifications after reconnection.
    if (isAdmin) {
      try {
        const r = await fetch('/api/admin/notifications', { headers: { 'Accept': 'application/json' } });
        const d = await r.json();
        if (d && d.ok && Array.isArray(d.notifications) && d.notifications.length) {
          d.notifications.slice(0, 5).forEach((n) => isSeen('admin-notif-' + (n.id || n.notification_id)));
        }
      } catch (e) {}
      // Note: softRefreshOrdersSection/softRefreshConversationList are skipped
      // here — Socket.IO order_created/order_status events and the periodic
      // sync timer keep the UI current without expensive full-HTML fetches.
    }
    if (isCustomer) {
      try {
        const r = await fetch('/api/customer/notifications', { headers: { 'Accept': 'application/json' } });
        const d = await r.json();
        if (d && d.ok && Array.isArray(d.notifications) && d.notifications.length) {
          d.notifications.slice(0, 5).forEach((n) => isSeen('cust-notif-' + (n.id || n.notification_id)));
        }
      } catch (e) {}
      softRefreshCustomerOrders();
    }
    startSyncTimer();
  });

  function prependOrderRow(data) {
    const tbody = document.getElementById('orders-tbody') || document.querySelector('.admin-table tbody');
    if (!tbody || !data || !data.id) return false;
    if (tbody.querySelector('[data-order-id="' + data.id + '"]')) return true;
    const tr = document.createElement('tr');
    tr.dataset.orderId = data.id;
    const meta = document.querySelector('meta[name="csrf-token"]');
    const tok = meta ? meta.content : '';
    const esc = escapeHtml;
    tr.innerHTML =
      '<td>#' + esc(data.id) + '</td>' +
      '<td class="tracking-mono text-cyan-300"><a href="/admin/orders/' + esc(data.id) + '" class="hover:underline">' + esc(data.tracking_number || '-') + '</a></td>' +
      '<td><div class="font-medium text-slate-100">' + esc(data.full_name || '') + '</div></td>' +
      '<td class="text-sm"><div>' + esc(data.email || '') + '</div><div class="text-slate-400">-</div></td>' +
      '<td class="text-sm"><div>' + esc(data.service_required || '-') + '</div><div class="text-slate-400">' + esc(data.origin || '-') + ' → ' + esc(data.destination || '-') + '</div></td>' +
      '<td><span class="status-pill status-pending">pending</span></td>' +
      '<td class="text-sm">' + esc(data.submission_date || '') + '</td>' +
      '<td><div class="flex flex-wrap gap-2">' +
      '<a href="/admin/orders/' + esc(data.id) + '" class="btn-outline-cyan px-3 py-1.5 rounded-md text-xs font-semibold">View</a>' +
      '<form method="POST" action="/admin/orders/' + esc(data.id) + '/approve" onsubmit="return confirm(\'Approve order #' + esc(data.id) + '?\')">' +
      '<input type="hidden" name="csrf_token" value="' + esc(tok) + '">' +
      '<button type="submit" class="btn-cyan px-3 py-1.5 rounded-md text-xs font-semibold">Approve</button></form>' +
      '<button type="button" class="px-3 py-1.5 rounded-md text-xs font-semibold border border-rose-400/40 text-rose-300 bg-rose-500/10 hover:bg-rose-500/20" onclick="confirmReject(' + esc(data.id) + ', \'#' + esc(data.id) + '\')">Reject</button>' +
      '<form id="reject-form-' + esc(data.id) + '" method="POST" action="/admin/orders/' + esc(data.id) + '/reject" class="hidden">' +
      '<input type="hidden" name="csrf_token" value="' + esc(tok) + '">' +
      '<input type="hidden" name="rejection_reason" id="reject-reason-' + esc(data.id) + '"></form>' +
      '</div></td>';
    if (tbody.firstChild) tbody.insertBefore(tr, tbody.firstChild);
    else tbody.appendChild(tr);
    const empty = tbody.parentElement.querySelector('.empty-state');
    if (empty) empty.remove();
    return true;
  }

  function bumpPendingStat() {
    const el = document.getElementById('stat-pending');
    if (!el) return;
    const n = parseInt(el.textContent, 10);
    if (!isNaN(n)) el.textContent = n + 1;
  }

  async function softRefreshOrdersSection() {
    const tbody = document.getElementById('orders-tbody') || document.querySelector('.admin-table tbody');
    const statEl = document.getElementById('stat-pending');
    if (!tbody && !statEl) return;
    try {
      const r = await fetch(window.location.pathname + window.location.search, { headers: { 'Accept': 'text/html' } });
      const html = await r.text();
      const doc = new DOMParser().parseFromString(html, 'text/html');
      const freshTbody = doc.getElementById('orders-tbody') || doc.querySelector('.admin-table tbody');
      if (tbody && freshTbody && freshTbody.innerHTML !== tbody.innerHTML) {
        tbody.innerHTML = freshTbody.innerHTML;
      }
      const freshStat = doc.getElementById('stat-pending');
      if (statEl && freshStat) statEl.textContent = freshStat.textContent;
    } catch (e) {}
  }

  async function softRefreshConversationList() {
    if (!isAdmin) return;
    const list = document.getElementById('conversation-list');
    if (!list) return;
    try {
      const r = await fetch('/admin/chat', { headers: { 'Accept': 'text/html' } });
      if (!r.ok) {
        // HTTP 503 or other unsuccessful status during temporary outage:
        // preserve existing conversation list and return safely.
        // Do not redirect to login, do not clear auth/session data,
        // do not show error toasts. Next scheduled sync or successful
        // reconnect will refresh normally.
        return;
      }
      const html = await r.text();
      const doc = new DOMParser().parseFromString(html, 'text/html');
      const fresh = doc.getElementById('conversation-list');
      if (fresh) list.innerHTML = fresh.innerHTML;
    } catch (e) {}
  }

  let activeConvId = null;
  let lastMsgId = 0;
  let syncTimer = null;
  let syncInProgress = false;
  let syncRetryDelay = 30000;

  function getActiveConversationId() {
    // On the customer Messages page, the history view is the active
    // conversation when it is open (it may differ from the Live Chat
    // conversation). Fall back to the classic chat/form elements, then the
    // Live Chat form, and finally the reply form's action URL.
    const history = document.getElementById('messages-history-container');
    const historyView = document.getElementById('messages-history-view');
    if (history && history.dataset.conversationId && Number(history.dataset.conversationId) > 0 &&
        (!historyView || historyView.offsetParent !== null)) {
      return Number(history.dataset.conversationId);
    }
    const cbox = document.getElementById('chat-messages');
    if (cbox && cbox.dataset.conversationId && Number(cbox.dataset.conversationId) > 0) {
      return Number(cbox.dataset.conversationId);
    }
    const live = document.getElementById('live-chat-messages');
    if (live && live.dataset.conversationId && Number(live.dataset.conversationId) > 0) {
      return Number(live.dataset.conversationId);
    }
    const aform = document.getElementById('admin-chat-form') || document.getElementById('live-chat-form');
    if (aform && aform.dataset.conversationId && Number(aform.dataset.conversationId) > 0) {
      return Number(aform.dataset.conversationId);
    }
    const replyForm = document.getElementById('messages-reply-form');
    if (replyForm) {
      const match = replyForm.action.match(/\/conversations\/(\d+)\/messages/);
      if (match && Number(match[1]) > 0) return Number(match[1]);
    }
    return null;
  }

  function noteLastMessage(messages) {
    if (!Array.isArray(messages) || !messages.length) return;
    const maxId = Math.max(...messages.map((m) => Number(m.id)).filter((n) => n > 0));
    if (maxId > lastMsgId) lastMsgId = maxId;
  }

  async function syncChatHistory(incremental) {
    const convId = getActiveConversationId();
    if (!convId) return;
    let url;
    if (isAdmin) {
      url = incremental
        ? `/api/chat/admin/conversations/${convId}/messages?after=${lastMsgId}&mark=0`
        : `/api/chat/admin/conversations/${convId}/messages`;
    } else {
      // Use the ownership-checked conversation endpoint so the customer syncs
      // the active conversation (and never a different fallback conversation).
      // It has no incremental filter; the client dedupes by message id.
      url = `/api/customer/conversations/${convId}/messages`;
    }
    try {
      const r = await fetch(url, { headers: { 'Accept': 'application/json' } });
      const d = await r.json();
      if (d && d.ok && Array.isArray(d.messages)) {
        if (!incremental) lastMsgId = 0;
        noteLastMessage(d.messages);
        d.messages.forEach((m) => appendChatMessage(m, isAdmin ? 'admin' : 'customer'));
      }
    } catch (e) {}
  }

  // Periodic safety-net sync: even with a live socket, every 30s check the
  // active conversation for messages missed by another tab/device. Only the
  // active conversation is fetched (cheap), and it is incremental.
  // Socket.IO is the primary delivery mechanism; this timer is a backstop.
  async function reconcileAll() {
    if (syncInProgress) return;
    syncInProgress = true;
    try {
      await syncChatHistory(true);
      await refreshUnread();
      if (isAdmin) {
        await softRefreshOrdersSection();
        await softRefreshConversationList();
        try {
          const r = await fetch('/api/admin/contact/unread-count', { headers: { 'Accept': 'application/json' } });
          const d = await r.json();
          if (d && d.ok) {
            const el = document.getElementById('stat-contact-unread');
            if (el) el.textContent = d.count;
          }
        } catch (e) {}
      }
      if (isCustomer) await loadCustomerConversations();
      syncRetryDelay = 30000;
    } catch (e) {
      // Back off on failure, but never clear session/auth state.
      syncRetryDelay = Math.min(syncRetryDelay * 2, 120000);
    } finally {
      syncInProgress = false;
    }
  }

  function startSyncTimer() {
    if (syncTimer) return;
    syncTimer = setInterval(() => {
      reconcileAll();
    }, 30000);
  }

  socket.on('order_created', (data) => {
    if (!data || isSeen('order-created-' + data.id)) return;
    if (isCustomer) {
      softRefreshCustomerOrders();
      return;
    }
    if (!isAdmin) return;
    toast('New order #' + (data && data.id) + ' from ' + (data && data.full_name) + ' (' + (data && data.tracking_number) + ')', 'info');
    const badge = document.getElementById('orders-live-indicator');
    if (badge) badge.classList.remove('hidden');
    bumpPendingStat();
    if (!prependOrderRow(data)) {
      // Not on an orders list view; counts/badges already updated above.
    }
  });

  socket.on('order_status', (data) => {
    if (!data || isSeen('order-status-' + data.id + '-' + data.status)) return;
    if (isAdmin) toast('Order #' + data.id + ' is now ' + data.status, 'info');
    if (isCustomer) toast('Your order ' + (data.tracking_number || ('#' + data.id)) + ' is now ' + data.status, 'success');
    const pill = document.querySelector('[data-order-status-for="' + data.id + '"]');
    if (pill) {
      pill.textContent = data.status;
      pill.className = 'status-pill status-' + data.status;
    } else if (isAdmin) {
      softRefreshOrdersSection();
    } else if (isCustomer) {
      softRefreshCustomerOrders();
    }
  });

  socket.on('contact_inquiry', (data) => {
    if (!isAdmin || !data) return;
    const id = data.id;
    if (id && isSeen('contact-inquiry-' + id)) return;
    try {
      fetch('/api/admin/contact/unread-count', { headers: { 'Accept': 'application/json' } })
        .then(r => r.json())
        .then(d => {
          if (d && d.ok) {
            const el = document.getElementById('stat-contact-unread');
            if (el) el.textContent = d.count;
          }
        }).catch(() => {});
    } catch (e) {}
    toast('New contact inquiry received', 'info');
    playNotificationSound();
  });

  socket.on('chat_message', (payload) => {
    if (!payload || !payload.message) return;
    const msg = payload.message;
    if (isSeen('chat-msg-' + msg.id)) return;
    const convId = getActiveConversationId();
    if (convId && Number(payload.conversation_id) === convId) {
      appendChatMessage(msg, isAdmin ? 'admin' : 'customer');
      // mark read via API best-effort
      if (isAdmin) fetch('/api/chat/admin/conversations/' + convId + '/messages', { headers: { 'Accept': 'application/json' } }).catch(()=>{});
      if (isCustomer) fetch(`/api/customer/conversations/${convId}/messages`, { headers: { 'Accept': 'application/json' } }).catch(()=>{});
    } else {
      // notify about messages in other conversations/pages
      if (isAdmin && msg.sender_role === 'customer') {
        toast('New chat message from customer', 'info');
        softRefreshConversationList();
      }
      if (isCustomer && msg.sender_role === 'admin') toast('New message from Nisanho admin', 'info');
    }
    refreshUnread();
    // If on the Messages tab page, refresh the conversation list so the
    // inbox shows the latest message and uncount without a page refresh.
    if (isCustomer) {
      const messagesPanel = document.getElementById('messages-tab-panel');
      if (messagesPanel && messagesPanel.style.display !== 'none') {
        loadCustomerConversations();
      }
    }
  });

  socket.on('admin_notification', (data) => {
    if (!isAdmin || !data) return;
    if (isSeen('admin-notif-' + (data.id || data.notification_id || data.message_id || data.order_id || Math.random()))) return;
    adminNotifUnreadCount += 1;
    const badge = document.getElementById('notification-badge');
    if (badge) { badge.textContent = adminNotifUnreadCount; badge.classList.remove('hidden'); }
    const customerName = data.customer_name || 'Customer';
    toast(`New message from ${escapeHtml(customerName)}`, 'info');
    playNotificationSound();
    refreshUnread();
    prependAdminNotification(data);
  });

  socket.on('customer_notification', (data) => {
    if (!isCustomer || !data) return;
    if (isSeen('cust-notif-' + (data.id || data.notification_id || data.message_id || data.order_id || Math.random()))) return;
    customerNotifUnreadCount += 1;
    const badge = document.getElementById('customer-notification-badge');
    if (badge) { badge.textContent = customerNotifUnreadCount; badge.classList.remove('hidden'); }
    const content = data.content || data.notification_content || 'New notification';
    toast(content, 'info');
    playNotificationSound();
    refreshUnread();
    prependCustomerNotification(data);
    // If dropdown is open, reload it to show full list
    const dropdown = document.getElementById('customer-notification-dropdown');
    if (dropdown && !dropdown.classList.contains('hidden')) {
      loadCustomerNotifications();
    }
  });

  function wireForm(formId, inputId, postUrlFn) {
    const form = document.getElementById(formId);
    const input = document.getElementById(inputId);
    if (!form || !input) return;
    const submitBtn = form.querySelector('button[type="submit"], input[type="submit"]');
    const originalBtnHtml = submitBtn ? submitBtn.innerHTML : null;
    let sending = false;

    // Enter-to-send: Submit on Enter (without Shift), newline on Shift+Enter.
    input.addEventListener('keydown', (e) => {
      if (e.key === 'Enter' && !e.shiftKey && !sending) {
        e.preventDefault();
        form.requestSubmit ? form.requestSubmit() : form.dispatchEvent(new Event('submit', { cancelable: true }));
      }
    });

    form.addEventListener('submit', async (e) => {
      e.preventDefault();
      if (sending) return;
      const body = (input.value || '').trim();
      if (!body) return;
      const url = postUrlFn(form);
      sending = true;
      form.setAttribute('data-sending', 'true');
      if (submitBtn) {
        submitBtn.disabled = true;
        submitBtn.innerHTML = '<i class="fa-solid fa-paper-plane mr-2"></i>Sending…';
      }
      try {
        const r = await fetch(url, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf, 'Accept': 'application/json' },
          body: JSON.stringify({ body })
        });
        const d = await r.json();
        if (d && d.ok && d.message) {
          input.value = '';
          appendChatMessage(d.message, isAdmin ? 'admin' : 'customer');
          if (isAdmin) softRefreshConversationList();
          toast('Message sent', 'success');
        } else {
          toast((d && d.error) || 'Failed to send message.', 'error');
        }
      } catch (err) {
        toast('Failed to send message. Check your connection and try again — your text is kept.', 'error');
      } finally {
        sending = false;
        form.removeAttribute('data-sending');
        if (submitBtn) {
          submitBtn.disabled = false;
          if (originalBtnHtml !== null) submitBtn.innerHTML = originalBtnHtml;
        }
        input.focus();
      }
    });
  }

wireForm('admin-chat-form', 'admin-chat-input', (form) => '/api/chat/admin/conversations/' + form.dataset.conversationId + '/messages');
wireForm('customer-chat-form', 'customer-chat-input', () => '/api/chat/customer/messages');
wireForm('live-chat-form', 'live-chat-input', () => '/api/chat/customer/messages');

// Exposed tab switching for customer Messages / Live Chat pages.
window.switchTab = function(tabName) {
  const messagesTab = document.getElementById('tab-messages');
  const liveChatTab = document.getElementById('tab-live-chat');
  const messagesPanel = document.getElementById('messages-tab-panel');
  const liveChatPanel = document.getElementById('live-chat-tab-panel');

  if (!messagesTab || !liveChatTab || !messagesPanel || !liveChatPanel) return;

  if (tabName === 'messages') {
    messagesTab.classList.remove('text-slate-400', 'bg-transparent', 'border-transparent');
    messagesTab.classList.add('text-cyan-400', 'bg-cyan-500/10', 'border-b-2', 'border-cyan-400');
    messagesTab.setAttribute('aria-selected', 'true');
    liveChatTab.classList.remove('text-cyan-400', 'bg-cyan-500/10', 'border-b-2', 'border-cyan-400');
    liveChatTab.classList.add('text-slate-400', 'bg-transparent', 'border-transparent');
    liveChatTab.setAttribute('aria-selected', 'false');
    messagesPanel.style.display = 'block';
    liveChatPanel.style.display = 'none';
    // Refresh unread count and conversation list when entering Messages tab.
    refreshUnread();
    loadCustomerConversations();
  } else {
    liveChatTab.classList.remove('text-slate-400', 'bg-transparent', 'border-transparent');
    liveChatTab.classList.add('text-cyan-400', 'bg-cyan-500/10', 'border-b-2', 'border-cyan-400');
    liveChatTab.setAttribute('aria-selected', 'true');
    messagesTab.classList.remove('text-cyan-400', 'bg-cyan-500/10', 'border-b-2', 'border-cyan-400');
    messagesTab.classList.add('text-slate-400', 'bg-transparent', 'border-transparent');
    messagesTab.setAttribute('aria-selected', 'false');
    messagesPanel.style.display = 'none';
    liveChatPanel.style.display = 'block';
  }
};

// Load conversation list for Messages tab (inbox view).
  function showInboxError(message) {
    const list = document.getElementById('messages-conversation-list');
    if (!list) return;
    const hasRendered = !!list.querySelector('.conversation-item') || /No conversations yet/.test(list.innerHTML);
    let banner = document.getElementById('messages-inbox-error');
    if (hasRendered) {
      // Preserve the server-rendered list on a transient API failure and show
      // the error alongside it instead of wiping the inbox.
      if (!banner) {
        banner = document.createElement('div');
        banner.id = 'messages-inbox-error';
        banner.className = 'mb-3 rounded-lg border border-rose-500/30 bg-rose-500/10 px-3 py-2 text-xs text-rose-300';
        list.parentNode.insertBefore(banner, list.firstChild);
      }
      banner.textContent = message;
    } else {
      if (banner) banner.remove();
      list.innerHTML = '<div class="empty-state text-rose-400">' + message + '</div>';
    }
  }

  function clearInboxError() {
    const banner = document.getElementById('messages-inbox-error');
    if (banner) banner.remove();
  }

  async function loadCustomerConversations() {
    const list = document.getElementById('messages-conversation-list');
    if (!list) return;
    try {
      const r = await fetch('/api/customer/conversations', { headers: { 'Accept': 'application/json' } });
      if (!r.ok) {
        showInboxError(r.status === 503
          ? 'Live inbox is temporarily unavailable. Please try again shortly.'
          : 'Unable to load conversations. Please refresh the page.');
        return;
      }
      const d = await r.json();
      if (!d || !d.ok) {
        showInboxError('Unable to load conversations. Please refresh the page.');
        return;
      }
      clearInboxError();
      renderCustomerConversations(d.conversations || []);
    } catch (e) {
      showInboxError('Unable to load conversations. Please check your connection.');
    }
  }

function renderCustomerConversations(conversations) {
  const list = document.getElementById('messages-conversation-list');
  if (!list) return;
  if (!conversations || conversations.length === 0) {
    list.innerHTML = '<div class="empty-state py-8 text-center"><i class="fa-solid fa-inbox text-slate-600 text-2xl mb-3"></i><p class="text-slate-400 text-sm">No conversations yet. Start a new conversation from Live Chat.</p></div>';
    return;
  }
  list.innerHTML = conversations.map(c => {
    const unread = c.unread_count || 0;
    const lastBody = c.last_body || 'No messages yet';
    const lastAt = c.last_message_at || c.updated_at || c.created_at || '';
    const lastSender = c.last_sender_role === 'admin' ? 'Nisanho Admin' : 'You';
    return `
      <div class="conversation-item p-4 border border-slate-700/30 rounded-lg bg-[#050814]/40 hover:bg-slate-800/30 cursor-pointer transition-colors mb-3 group" onclick="openCustomerConversation(${c.id})">
        <div class="flex justify-between items-start">
          <div>
            <div class="flex items-center gap-2 mb-1">
              <span class="text-sm font-semibold text-slate-100">Support Conversation</span>
              <span id="conv-unread-${c.id}" class="inline-flex items-center justify-center min-w-[1.25rem] h-5 px-1.5 rounded-full bg-orange-500 text-white text-[10px] font-bold ${unread == 0 ? 'hidden' : 'inline-flex'}">${unread}</span>
            </div>
            <div class="text-sm text-slate-400 mb-2">${escapeHtml(lastBody)}</div>
            <div class="flex items-center gap-1 text-xs text-slate-500">
              <span class="font-medium text-slate-300">${escapeHtml(lastSender)}</span>
              <span>${escapeHtml(String(lastAt))}</span>
            </div>
          </div>
          <div class="text-right">
            <div class="text-xs font-medium text-cyan-400">Open</div>
          </div>
        </div>
      </div>
    `;
  }).join('');
}

window.openCustomerConversation = function(convId) {
  // Navigate to Messages page with conversation opened via API then show history view.
  fetch('/api/customer/conversations/' + convId + '/messages', {
    headers: { 'Accept': 'application/json' }
  })
  .then(r => r.json())
  .then(d => {
    if (d && d.ok) {
      const listView = document.getElementById('messages-conversation-list');
      const historyView = document.getElementById('messages-history-view');
      const container = document.getElementById('messages-history-container');
      if (listView) listView.style.display = 'none';
      if (historyView) historyView.classList.remove('hidden');
      if (container) {
        container.innerHTML = '';
        container.setAttribute('data-conversation-id', convId);
        if (d.messages && d.messages.length) {
          d.messages.forEach(m => {
            const div = document.createElement('div');
            const mine = m.sender_role === 'customer';
            const who = mine ? 'You' : 'Nisanho Admin';
            const cls = mine ? 'justify-end' : 'justify-start';
            const bg = mine ? 'bg-cyan-600/20 border-cyan-400/30 text-cyan-50' : 'bg-slate-800/60 border-slate-600/40 text-slate-100';
            div.className = 'flex ' + cls;
            div.dataset.messageId = m.id;
            div.innerHTML = '<div class="max-w-[80%] rounded-xl px-4 py-2 border ' + bg + '">' +
              '<div class="text-[11px] uppercase tracking-wide opacity-70 mb-1">' + escapeHtml(who) + '</div>' +
              '<div class="whitespace-pre-wrap break-words text-sm">' + escapeHtml(m.body || '') + '</div>' +
              '<div class="text-[10px] opacity-60 mt-1">' + escapeHtml(m.created_at || '') + '</div>' +
              '</div>';
            container.appendChild(div);
          });
          container.scrollTop = container.scrollHeight;
        } else {
          container.innerHTML = '<div class="empty-state">No messages yet.</div>';
        }
      }
      const form = document.getElementById('messages-reply-form');
      if (form) form.action = '/api/customer/conversations/' + convId + '/messages';
      const input = document.getElementById('messages-reply-input');
      if (input) input.focus();
    }
  })
  .catch(() => {});
};

  let pollTick = 0;
  async function pollFallback() {
    pollTick += 1;
    if (!(socket && socket.connected)) {
      // Socket.IO disconnected (e.g. Render Free spin-down): sync via REST.
      lastMsgId = 0;
      await refreshUnread();
      await syncChatHistory(false);
      if (isCustomer) loadCustomerConversations();
      if (isAdmin) { softRefreshOrdersSection(); softRefreshConversationList(); }
    }
    // Always reconcile lightly even when connected (guarded).
    reconcileAll();
  }

  let lastWakeSync = 0;
  function handleWake() {
    const now = Date.now();
    if (now - lastWakeSync < 30000 && socket.connected) return;
    lastWakeSync = now;
    // Resuming from sleep/spin-down: force a full resync so the UI catches up.
    if (!socket.connected) socket.connect();
    lastMsgId = 0;
    reconcileAll();
  }
  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState === 'visible') handleWake();
  });
  window.addEventListener('online', handleWake);
  window.addEventListener('focus', handleWake);

  initCustomerNotificationDropdown();
  lastMsgId = 0;
  reconcileAll();
  startSyncTimer();
  setInterval(pollFallback, 25000);
}

if (document.readyState === "loading") {
  document.addEventListener("DOMContentLoaded", initNisanhoRealtime);
} else {
  initNisanhoRealtime();
}

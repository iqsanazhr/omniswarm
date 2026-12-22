(() => {
  let csrfToken = '';
  let lang = localStorage.getItem('omni_lang') || 'id';
  let lastTriggerEl = null;
  let allPluginsCache = [];
  let allToolsCache = [];
  let auditEventsCache = [];
  let liveState = {
    status: null,
    system: null,
    gateway: null,
    tunnel: null,
    config: null,
    plugins: [],
    jobs: [],
    approvals: [],
    accounts: [],
    routingStrategy: 'priority_failover',
    pinnedAccountId: null,
    usage: null,
    security: null
  };
  let usageFilter = { range: '24h', account_id: '', status: '' };
  let cooldownTimer = null;
  let connectState = { target: 'claude', showSecrets: false, loading: false, error: '', data: null };
  let lastIssuedMcpToken = '';

  const I18N = {
    id: {
      login_sub: 'Pusat Kontrol Daemon Lokal (127.0.0.1)',
      login_where_title: 'Di mana token admin?',
      login_where_desc: 'Salin isi file admin-token.txt di folder gemini-omni untuk masuk ke dashboard lokal.',
      login_token_label: 'Token Admin (admin-token.txt)',
      login_totp_label: 'Kode TOTP (6 digit)',
      login_submit: 'Masuk ke Pusat Kontrol',
      btn_show: 'Lihat',
      btn_hide: 'Sembunyi',
      btn_theme: 'Tema',
      btn_refresh: 'Segarkan',
      btn_emergency: 'Kill Darurat',
      btn_logout: 'Keluar',
      btn_close: 'Tutup',
      btn_copy: 'Salin',
      btn_send: 'Kirim Perintah',
      btn_search: 'Cari Skill',
      btn_sync_skills: 'Sinkronkan Skill',
      btn_sync_plugins: 'Sinkronkan Semua Plugin',
      btn_open_guide: 'Lihat Panduan Lengkap',
      btn_start_tunnel: 'Buka Tunnel MCP',
      btn_stop_tunnel: 'Hentikan Tunnel',
      btn_add_mcp: 'Tambah Server MCP',
      btn_save_cookies: 'Simpan Cookie Pool',
      btn_save_memory: 'Simpan Memory',
      btn_save_rules: 'Simpan Aturan',
      btn_save_config: 'Simpan Konfigurasi',
      btn_save_scope: 'Simpan Akses PC',
      btn_format_json: 'Rapikan JSON',
      grp_start: 'Utama',
      grp_work: 'Kerja',
      grp_system: 'Sistem & Keamanan',
      top_dashboard: 'Dasbor',
      top_accounts: 'Akun',
      top_usage: 'Usage',
      top_chat: 'Chat',
      top_skills: 'Skill',
      top_tools: 'Plugin',
      tab_dashboard: 'Dasbor',
      tab_accounts: 'Akun & Routing',
      tab_usage: 'Usage & Limit',
      tab_tutorial: 'Panduan Pemakaian',
      tab_chat: 'Chat Agen Lokal',
      tab_skills: 'Skill (FTS5)',
      tab_tools: 'Plugin & Tool',
      tab_gateway: 'Gateway API',
      tab_approvals: 'Persetujuan & Undo',
      tab_workspace: 'Ruang Kerja',
      tab_logs: 'Log & Pengaturan',
      acc_title: 'Akun & Routing',
      acc_sub: '',
      usage_title: 'Usage & Limit',
      usage_sub: '',
      dash_title: 'Ringkasan Sistem',
      dash_sub: '',
      onb_title: 'Kesiapan & Job',
      tunnel_title: 'Tunnel MCP',
      tunnel_desc: '',
      lbl_mode: 'Mode Tunnel',
      lbl_expose: 'Eksposur Tailscale',
      lbl_https_port: 'Port HTTPS',
      lbl_tunnel_url: 'URL Endpoint MCP Aktif',
      jobs_title: 'Job Latar Belakang',
      jobs_desc: 'Perintah panjang yang dipantau ProcessSupervisor.',
      tut_title: 'Panduan Pemakaian',
      tut_sub: '',
      tut_ports_title: 'Peta 3 Port Layanan',
      tut_cli_title: 'Perintah CLI Cepat (PowerShell)',
      chat_title: 'Chat Agen Lokal',
      chat_sub: '',
      chat_empty: 'Belum ada percakapan. Pilih contoh di atas atau ketik perintah di bawah.',
      skills_title: 'Skill (FTS5)',
      skills_sub: '',
      tools_page_title: 'Plugin & Tool',
      tools_page_sub: '',
      plugins_card_title: 'Plugin Terdeteksi (REA, rust-anything, AGY, Claude)',
      custom_mcp_summary: 'Tambah atau Kelola Server MCP Custom',
      policies_title: 'Kebijakan Tool',
      gw_title: 'Gateway & Cookie',
      gw_sub: '',
      gw_cookie_title: 'Perbarui Cookie Pool',
      gw_cookie_hint: 'Tempel string cookie (pisahkan multi-akun dengan |) atau JSON dari ekstensi Chrome 1-Click Push.',
      gw_cookie_lbl: 'Cookie String / JSON',
      gw_test_title: 'Contoh Pemakaian API Gateway',
      gw_test_desc: 'Arahkan client OpenAI SDK atau script ke URL lokal berikut:',
      app_title: 'Persetujuan & Undo',
      app_sub: '',
      app_pending_title: 'Menunggu Persetujuan',
      app_undo_title: 'Snapshot Undo File',
      ws_title: 'Memori & Aturan',
      ws_sub: '',
      ws_mem_desc: '',
      ws_rules_desc: '',
      logs_title: 'Log & Pengaturan',
      logs_sub: '',
      logs_audit_title: 'Audit Log Terbaru',
      scope_title: 'Akses PC & Keamanan',
      scope_sub: 'Folder sistem, file rahasia, dan tool destruktif tetap dilindungi.',
      scope_mode_lbl: 'Mode Akses PC',
      scope_appr_lbl: 'Persetujuan Tool Mutating',
      scope_timeout_lbl: 'Timeout Approval (detik)',
      scope_proj_lbl: 'Folder Diizinkan (1 path per baris, untuk Project/Combined)',
      scope_apps_lbl: 'Aplikasi / Window Diizinkan (1 kata kunci per baris)',
      scope_gui_lbl: 'Batasi tool GUI global jika tanpa target aplikasi',
      conn_title: 'Hubungkan Client AI (Connect Snippets)',
      conn_sub: 'Salin konfigurasi siap pakai untuk Claude Code, OpenCode, Codex, atau Cursor memakai port dan model aktif daemon ini.',
      conn_show_secrets: 'Tampilkan secret',
      conn_loading: 'Memuat snippet konfigurasi...',
      sec_tok_title: 'Generator Token MCP TTL (omni1)',
      sec_tok_sub: 'Terbitkan bearer token sementara ber-HMAC untuk client MCP jarak jauh tanpa membagikan master token statis.',
      sec_tok_ttl_lbl: 'Masa Berlaku (TTL)',
      sec_tok_scope_lbl: 'Cakupan (Scope)',
      sec_tok_ip_lbl: 'Ikat ke IP (opsional)',
      sec_tok_custom_lbl: 'Durasi TTL Kustom (contoh: 45m, 2h, 7d)',
      btn_issue_mcp_tok: 'Buat Token TTL',
      sec_tok_issued_hdr: 'Token Baru Diterbitkan',
      btn_clear_screen: 'Bersihkan',
      btn_copy_auth_hdr: 'Salin Header Bearer',
      sec_status_title: 'Hardening, Fail2Ban & CDP',
      sec_status_sub: 'Pantau proteksi endpoint MCP, daftar IP terblokir, serta status profil auto-renew cookie.',
      btn_unban_all: 'Buka Semua Blokir',
      sec_loading: 'Memuat status keamanan...',
      sec_f2b_title: 'Fail2Ban IP',
      sec_cdp_title: 'Profil CDP Auto-Renew'
    },
    en: {
      login_sub: 'Local Daemon Control Center (127.0.0.1)',
      login_where_title: 'Where is the admin token?',
      login_where_desc: 'Copy the contents of admin-token.txt in your gemini-omni folder to sign in locally.',
      login_token_label: 'Admin Token (admin-token.txt)',
      login_totp_label: 'TOTP Code (6 digits)',
      login_submit: 'Sign In to Control Center',
      btn_show: 'Show',
      btn_hide: 'Hide',
      btn_theme: 'Theme',
      btn_refresh: 'Refresh',
      btn_emergency: 'Emergency Kill',
      btn_logout: 'Sign Out',
      btn_close: 'Close',
      btn_copy: 'Copy',
      btn_send: 'Send Command',
      btn_search: 'Search Skills',
      btn_sync_skills: 'Sync Skills',
      btn_sync_plugins: 'Sync All Plugins',
      btn_open_guide: 'Open Full Guide',
      btn_start_tunnel: 'Start MCP Tunnel',
      btn_stop_tunnel: 'Stop Tunnel',
      btn_add_mcp: 'Add MCP Server',
      btn_save_cookies: 'Update Cookie Pool',
      btn_save_memory: 'Save Memory',
      btn_save_rules: 'Save Rules',
      btn_save_config: 'Save Config',
      btn_save_scope: 'Save PC Access',
      btn_format_json: 'Format JSON',
      grp_start: 'Primary',
      grp_work: 'Workspace',
      grp_system: 'System & Security',
      top_dashboard: 'Dashboard',
      top_accounts: 'Accounts',
      top_usage: 'Usage',
      top_chat: 'Chat',
      top_skills: 'Skills',
      top_tools: 'Plugins',
      tab_dashboard: 'Dashboard',
      tab_accounts: 'Accounts & Routing',
      tab_usage: 'Usage & Limits',
      tab_tutorial: 'Usage Guide',
      tab_chat: 'Local Agent Chat',
      tab_skills: 'Skills (FTS5)',
      tab_tools: 'Plugins & Tools',
      tab_gateway: 'Gateway API',
      tab_approvals: 'Approvals & Undo',
      tab_workspace: 'Memory & Rules',
      acc_title: 'Accounts & Routing',
      acc_sub: '',
      usage_title: 'Usage & Limit',
      usage_sub: '',
      tab_logs: 'Logs & Config',
      dash_title: 'System Overview',
      dash_sub: '',
      onb_title: 'Readiness & Jobs',
      tunnel_title: 'MCP Tunnel',
      tunnel_desc: 'Expose MCP server (:8767) over HTTPS for remote AI clients.',
      lbl_mode: 'Tunnel Mode',
      lbl_expose: 'Tailscale Exposure',
      lbl_https_port: 'HTTPS Port',
      lbl_tunnel_url: 'Active MCP Endpoint URL',
      jobs_title: 'Background Jobs',
      jobs_desc: 'Long-running commands tracked by ProcessSupervisor.',
      tut_title: 'Guide',
      tut_sub: '',
      tut_ports_title: '3 Service Ports Map',
      tut_cli_title: 'Quick CLI Commands (PowerShell)',
      chat_title: 'Local Agent Chat',
      chat_sub: '',
      chat_empty: 'No messages yet. Pick a starter prompt above or type below.',
      skills_title: 'Skills (FTS5)',
      skills_sub: '',
      tools_page_title: 'Plugins & Tools',
      tools_page_sub: '',
      plugins_card_title: 'Discovered Plugins (REA, rust-anything, AGY, Claude)',
      custom_mcp_summary: 'Add or Manage Custom MCP Servers',
      policies_title: 'Tool Policies',
      gw_title: 'Gateway & Cookies',
      gw_sub: '',
      gw_cookie_title: 'Update Cookie Pool',
      gw_cookie_hint: 'Paste cookie string (separate multi-accounts with |) or JSON from Chrome 1-Click Push.',
      gw_cookie_lbl: 'Cookie String / JSON',
      gw_test_title: 'Gateway API Quick Test',
      gw_test_desc: 'Point any OpenAI SDK client or script to this local URL:',
      app_title: 'Approvals & Undo',
      app_sub: '',
      app_pending_title: 'Pending Approvals',
      app_undo_title: 'File Undo Snapshots',
      ws_title: 'Memory & Rules',
      ws_sub: '',
      ws_mem_desc: '',
      ws_rules_desc: '',
      logs_title: 'Logs & Config',
      logs_sub: '',
      logs_audit_title: 'Recent Audit Events',
      scope_title: 'PC Access & Security',
      scope_sub: 'System folders, secret files, and destructive tools stay protected.',
      scope_mode_lbl: 'PC Access Mode',
      scope_appr_lbl: 'Mutating Tool Approval',
      scope_timeout_lbl: 'Approval Timeout (sec)',
      scope_proj_lbl: 'Allowed Folders (1 path per line, for Project/Combined)',
      scope_apps_lbl: 'Allowed Apps / Windows (1 keyword per line)',
      scope_gui_lbl: 'Restrict global GUI tools when no target app is specified',
      conn_title: 'Connect AI Clients (Snippets)',
      conn_sub: 'Copy ready-to-use configuration for Claude Code, OpenCode, Codex, or Cursor using active daemon ports and models.',
      conn_show_secrets: 'Show secrets',
      conn_loading: 'Loading configuration snippets...',
      sec_tok_title: 'MCP TTL Token Generator (omni1)',
      sec_tok_sub: 'Mint short-lived HMAC bearer tokens for remote MCP clients instead of sharing the static master token.',
      sec_tok_ttl_lbl: 'Time to Live (TTL)',
      sec_tok_scope_lbl: 'Scope',
      sec_tok_ip_lbl: 'Bind to IP (optional)',
      sec_tok_custom_lbl: 'Custom TTL Duration (e.g. 45m, 2h, 7d)',
      btn_issue_mcp_tok: 'Issue TTL Token',
      sec_tok_issued_hdr: 'Issued Token',
      btn_clear_screen: 'Clear',
      btn_copy_auth_hdr: 'Copy Bearer Header',
      sec_status_title: 'Hardening, Fail2Ban & CDP',
      sec_status_sub: 'Inspect MCP endpoint hardening flags, blocked IPs, and per-account cookie auto-renew profiles.',
      btn_unban_all: 'Unban All',
      sec_loading: 'Loading security status...',
      sec_f2b_title: 'Fail2Ban IPs',
      sec_cdp_title: 'CDP Auto-Renew Profiles'
    }
  };

  function t(key) {
    return (I18N[lang] && I18N[lang][key]) || I18N.id[key] || key;
  }

  function escapeHtml(str) {
    return String(str == null ? '' : str)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function formatPct(val, maxDecimals = 1) {
    const n = Number(val);
    if (!Number.isFinite(n)) return '0';
    const clamped = Math.max(0, Math.min(100, n));
    return clamped.toFixed(maxDecimals).replace(/\.0+$/, '');
  }

  function formatInt(val) {
    const n = Number(val);
    return Number.isFinite(n) ? String(Math.round(n)) : '0';
  }

  function updateThemeButtonLabels() {
    const isDark = document.body.classList.contains('dark');
    const lbl = isDark
      ? (lang === 'en' ? 'Switch to light theme' : 'Ganti ke tema terang')
      : (lang === 'en' ? 'Switch to dark theme' : 'Ganti ke tema gelap');
    ['themeBtn', 'loginThemeBtn'].forEach((id) => {
      const el = document.getElementById(id);
      if (!el) return;
      el.setAttribute('title', lbl);
      el.setAttribute('aria-label', lbl);
      el.setAttribute('aria-pressed', String(isDark));
    });
  }

  function applyTheme(theme) {
    const isDark = theme === 'dark';
    document.body.classList.toggle('dark', isDark);
    localStorage.setItem('omni_theme', isDark ? 'dark' : 'light');
    updateThemeButtonLabels();
  }

  function applyLang(nextLang) {
    lang = nextLang === 'en' ? 'en' : 'id';
    localStorage.setItem('omni_lang', lang);
    document.documentElement.lang = lang;
    document.querySelectorAll('[data-i18n]').forEach((el) => {
      const k = el.getAttribute('data-i18n');
      if (I18N[lang][k]) el.textContent = I18N[lang][k];
    });
    document.querySelectorAll('[data-i18n-title]').forEach((el) => {
      const k = el.getAttribute('data-i18n-title');
      if (I18N[lang][k]) {
        el.setAttribute('title', I18N[lang][k]);
        el.setAttribute('aria-label', I18N[lang][k]);
      }
    });
    updateThemeButtonLabels();
    renderOnboardingAndTutorial();
  }

  function showToast(message, kind = 'info') {
    const region = document.getElementById('toastRegion');
    const div = document.createElement('div');
    div.className = `toast toast-${kind}`;
    div.textContent = message;
    region.appendChild(div);
    setTimeout(() => div.remove(), 3800);
  }

  async function api(path, opts = {}) {
    const headers = Object.assign({ 'Content-Type': 'application/json' }, opts.headers || {});
    if (csrfToken && opts.method && opts.method !== 'GET') headers['X-CSRF-Token'] = csrfToken;
    try {
      const res = await fetch(path, Object.assign({}, opts, { headers }));
      if (res.status === 401) showLogin();
      const text = await res.text();
      try {
        return { ok: res.ok, status: res.status, data: JSON.parse(text) };
      } catch {
        return { ok: res.ok, status: res.status, data: text };
      }
    } catch (err) {
      return { ok: false, status: 0, data: { error: err.message || 'Network error' } };
    }
  }

  function showLogin() {
    document.getElementById('loginView').classList.remove('hidden');
    document.getElementById('appView').classList.add('hidden');
  }

  function showApp() {
    document.getElementById('loginView').classList.add('hidden');
    document.getElementById('appView').classList.remove('hidden');
    refreshAll();
    connectSse();
    startCooldownTicker();
  }

  function closeAccountDropdown() {
    const dd = document.getElementById('acctDropdown');
    const btn = document.getElementById('acctSwitcherBtn');
    if (dd) dd.classList.add('hidden');
    if (btn) btn.setAttribute('aria-expanded', 'false');
  }

  function switchTab(tabName) {
    document.querySelectorAll('#sidebarNav .nav').forEach((b) => {
      const isAct = b.dataset.tab === tabName;
      b.classList.toggle('active', isAct);
      if (isAct) b.setAttribute('aria-current', 'page');
      else b.removeAttribute('aria-current');
    });
    document.querySelectorAll('.top-pill-btn').forEach((b) => {
      const isAct = b.dataset.topTab === tabName;
      b.classList.toggle('active', isAct);
      if (isAct) b.setAttribute('aria-current', 'page');
      else b.removeAttribute('aria-current');
    });
    document.querySelectorAll('.tab').forEach((sec) => {
      sec.classList.toggle('active', sec.id === 'tab-' + tabName);
    });
    closeMobileDrawer();
    closeAccountDropdown();
    if (tabName !== 'gateway' && connectState.showSecrets) {
      connectState.showSecrets = false;
      const chk = document.getElementById('connectShowSecrets');
      if (chk) chk.checked = false;
      const warn = document.getElementById('connectSecretWarn');
      if (warn) {
        warn.textContent = '';
        warn.classList.add('hidden');
      }
      connectState.data = null;
    }
    if (tabName === 'usage') {
      refreshUsageOnly();
    } else if (tabName === 'gateway') {
      if (!connectState.data) loadConnectSnippets();
    } else if (tabName === 'logs') {
      refreshSecurityStatus();
    }
  }

  function closeMobileDrawer() {
    document.getElementById('sidebarNav').classList.remove('drawer-open');
    document.getElementById('drawerBackdrop').classList.add('hidden');
    document.getElementById('mobileMenuBtn').setAttribute('aria-expanded', 'false');
  }

  function openModal(title, bodyHtml, footerHtml = '') {
    lastTriggerEl = document.activeElement;
    document.getElementById('modalTitle').textContent = title;
    document.getElementById('modalBody').innerHTML = bodyHtml;
    const footer = document.getElementById('modalFooter');
    if (footerHtml) {
      footer.innerHTML = footerHtml;
      footer.classList.remove('hidden');
    } else {
      footer.innerHTML = '';
      footer.classList.add('hidden');
    }
    document.getElementById('appModal').classList.remove('hidden');
    document.getElementById('modalCloseBtn').focus();
  }

  function closeModal() {
    const modal = document.getElementById('appModal');
    if (modal.classList.contains('hidden')) return;
    modal.classList.add('hidden');
    if (lastTriggerEl && typeof lastTriggerEl.focus === 'function') {
      lastTriggerEl.focus();
    }
  }

  async function copyText(val, label) {
    if (!val) return;
    try {
      await navigator.clipboard.writeText(val);
      showToast(`${label} disalin ke clipboard`, 'ok');
    } catch {
      showToast('Gagal menyalin ke clipboard', 'err');
    }
  }

  async function refreshAll() {
    const uq = new URLSearchParams({ range: usageFilter.range });
    if (usageFilter.account_id) uq.set('account_id', usageFilter.account_id);
    if (usageFilter.status) uq.set('status', usageFilter.status);

    const [st, sys, gw, tools, ap, undo, mem, rules, audit, cfg, tun, plugs, jobs, customMcp, accs, usg, sec] = await Promise.all([
      api('/api/status'), api('/api/system'), api('/api/gateway/status'),
      api('/api/tools'), api('/api/approvals'), api('/api/undo'),
      api('/api/memory'), api('/api/agent-rules'), api('/api/logs/audit'), api('/api/config'),
      api('/api/tunnel/status'), api('/api/plugins'), api('/api/jobs'), api('/api/mcp-servers'),
      api('/api/accounts'), api(`/api/usage?${uq.toString()}`), api('/api/security/status')
    ]);

    if (st.ok) liveState.status = st.data;
    if (sys.ok) liveState.system = sys.data;
    if (gw.ok) {
      liveState.gateway = gw.data;
      renderChatModels(gw.data);
    }
    if (accs.ok) {
      liveState.accounts = accs.data.accounts || [];
      liveState.routingStrategy = accs.data.routing_strategy || 'priority_failover';
      liveState.pinnedAccountId = accs.data.pinned_account_id || null;
    }
    if (usg.ok) liveState.usage = usg.data;
    if (tun.ok) liveState.tunnel = tun.data;
    if (plugs.ok) {
      allPluginsCache = plugs.data.plugins || [];
      liveState.plugins = allPluginsCache;
    }
    if (jobs.ok) liveState.jobs = jobs.data.jobs || [];
    if (ap.ok) liveState.approvals = ap.data.approvals || [];

    if (st.ok && sys.ok) {
      const ramPctStr = formatPct(sys.data.ram_pct, 0);
      const cpuPctStr = formatPct(sys.data.cpu_pct, 1);
      const ramUsedMb = Math.round(Number(sys.data.ram_used_mb || 0));
      const ramTotalMb = Math.round(Number(sys.data.ram_total_mb || 0));
      const appRssRaw = Number(sys.data.daemon_rss_mb || 0);
      const appRssStr = appRssRaw >= 10 ? String(Math.round(appRssRaw)) : appRssRaw.toFixed(1);
      const ramUsedMbStr = formatInt(ramUsedMb);
      const ramTotalMbStr = formatInt(ramTotalMb);
      const pillEl = document.getElementById('statusPill');
      pillEl.textContent = `v${st.data.version} · RAM ${ramPctStr}% (${ramUsedMbStr} MB) · App ${appRssStr} MB`;
      pillEl.title = `Versi v${st.data.version} (klik untuk Changelog) · RAM Sistem: ${ramUsedMbStr} / ${ramTotalMbStr} MB (${ramPctStr}%) · Proses Gemini Omni: ${appRssRaw.toFixed(1)} MB`;
      const pendingCnt = liveState.approvals.filter((a) => a.status === 'pending').length;
      const badge = document.getElementById('pendingBadge');
      badge.textContent = String(pendingCnt);
      badge.classList.toggle('hidden', pendingCnt === 0);

      const usg24 = liveState.usage;
      const req24 = usg24 ? usg24.total_requests : 0;
      const ok24 = usg24 ? usg24.total_success : 0;
      const rl24 = usg24 ? usg24.total_429 : 0;
      const avgLat24 = Math.round(Number(usg24 ? usg24.avg_latency_ms : 0) || 0);
      const cdNow = liveState.accounts.filter((a) => a.status === 'cooldown').length;

      document.getElementById('statCards').innerHTML = `
        <div class="kpi-tile featured">
          <span class="kpi-label">Requests (${escapeHtml(usg24 ? usg24.range : '24j')})</span>
          <p class="kpi-val" title="${escapeHtml(formatInt(req24))}">${escapeHtml(formatInt(req24))}</p>
          <span class="kpi-sub">${escapeHtml(formatInt(ok24))} sukses · ${escapeHtml(avgLat24)} ms rata-rata</span>
        </div>
        <div class="kpi-tile">
          <span class="kpi-label">RAM Sistem</span>
          <p class="kpi-val" title="Sistem: ${escapeHtml(ramUsedMbStr)} / ${escapeHtml(ramTotalMbStr)} MB (${escapeHtml(ramPctStr)}%) · App: ${escapeHtml(appRssRaw.toFixed(1))} MB">${escapeHtml(ramPctStr)}% <small style="font-size:0.56em;font-weight:600;color:var(--muted)">(${escapeHtml(ramUsedMbStr)} MB)</small></p>
          <span class="kpi-sub">App ${escapeHtml(appRssStr)} MB · ${escapeHtml(formatInt(st.data.skills_indexed || 0))} skill</span>
        </div>
        <div class="kpi-tile">
          <span class="kpi-label">CPU</span>
          <p class="kpi-val" title="${escapeHtml(cpuPctStr)}%">${escapeHtml(cpuPctStr)}%</p>
          <span class="kpi-sub">${escapeHtml(liveState.jobs.filter((j) => j.status === 'running').length)} job berjalan</span>
        </div>
        <div class="kpi-tile">
          <span class="kpi-label">Cooldown / 429</span>
          <p class="kpi-val" title="${escapeHtml(formatInt(rl24))}">${escapeHtml(formatInt(rl24))}</p>
          <span class="kpi-sub">${cdNow > 0 ? `${cdNow} akun sedang cooldown` : 'Semua akun siap'}</span>
        </div>`;
    }

    renderAccountSwitcher();
    renderDashboardOverview();
    renderAccountsTab();
    renderUsageTab();
    if (tun.ok) renderTunnel(tun.data);
    renderJobs(liveState.jobs);
    renderOnboardingAndTutorial();

    if (gw.ok) {
      document.getElementById('gatewayCards').innerHTML = `
        <div class="card stat-card"><div class="muted">Port Gateway</div><p class="stat-val" title=":${escapeHtml(gw.data.gateway_port)}">:${escapeHtml(gw.data.gateway_port)}</p></div>
        <div class="card stat-card tone-teal"><div class="muted">Model Default</div><p class="stat-val" style="font-size:1.05rem" title="${escapeHtml(gw.data.default_model)}">${escapeHtml(gw.data.default_model)}</p></div>
        <div class="card stat-card tone-amber"><div class="muted">Akun di Pool</div><p class="stat-val">${escapeHtml(formatInt(gw.data.accounts_in_pool))}</p></div>
        <div class="card stat-card"><div class="muted">Stateful Session</div><p class="stat-val">${gw.data.stateful_sessions ? 'Aktif' : 'Mati'}</p></div>`;
    }

    if (tools.ok) {
      allToolsCache = tools.data.tools || [];
      const expSel = document.getElementById('mcpExposureSelect');
      if (expSel && tools.data.mcp_exposure_mode) {
        expSel.value = tools.data.mcp_exposure_mode;
      }
      populateToolCategories(allToolsCache);
      renderTools();
    }
    if (plugs.ok) renderPlugins();
    if (customMcp.ok) renderCustomMcp(customMcp.data.servers || []);
    if (ap.ok) renderApprovals(liveState.approvals);
    if (undo.ok) renderUndo(undo.data.snapshots || []);
    if (mem.ok) document.getElementById('memoryEditor').value = mem.data.content || '';
    if (rules.ok) document.getElementById('rulesEditor').value = rules.data.content || '';
    if (audit.ok) {
      auditEventsCache = audit.data.events || [];
      renderAuditLogs();
    }
    if (cfg.ok) {
      liveState.config = cfg.data;
      document.getElementById('configEditor').value = JSON.stringify(cfg.data, null, 2);
      renderAccessScope(cfg.data);
    }
    if (sec.ok) {
      liveState.security = sec.data;
      renderSecurityStatus(sec.data);
    } else {
      renderSecurityStatusError((sec.data && sec.data.error) || 'Gagal memuat status keamanan.');
    }
    if (!connectState.data || document.getElementById('tab-gateway').classList.contains('active')) {
      loadConnectSnippets();
    }
  }

  function syncThinkLevelVisibility() {
    const sel = document.getElementById('chatModel');
    const thinkEl = document.getElementById('chatThinkLevel');
    if (!sel || !thinkEl) return;
    const models = (liveState.gateway && liveState.gateway.available_models) || [];
    const cur = models.find((m) => m.id === sel.value);
    const opts = (cur && Array.isArray(cur.thinking_options)) ? cur.thinking_options : [];
    const supports = Boolean(cur && cur.supports_thinking_level && opts.length > 0);
    if (supports) {
      const prevThink = thinkEl.value;
      thinkEl.innerHTML = opts
        .map((lv) => `<option value="${escapeHtml(lv.id)}">${escapeHtml(lv.label || lv.id)}${lv.description ? ' - ' + escapeHtml(lv.description) : ''}</option>`)
        .join('');
      if (opts.some((lv) => lv.id === prevThink)) {
        thinkEl.value = prevThink;
      } else if (opts.some((lv) => lv.id === 'high')) {
        thinkEl.value = 'high';
      } else {
        thinkEl.value = opts[opts.length - 1].id;
      }
    }
    thinkEl.classList.toggle('hidden', !supports);
  }

  function formatTierLabel(tier) {
    const t = String(tier || 'fallback').toLowerCase();
    if (t === 'pro') return 'Pro';
    if (t === 'plus') return 'Plus';
    if (t === 'ultra') return 'Ultra';
    if (t === 'free') return 'Free';
    if (t === 'workspace') return 'Workspace';
    if (t === 'anonymous') return 'Anonim';
    return 'Fallback';
  }

  function renderChatModels(gwData) {
    const sel = document.getElementById('chatModel');
    const models = gwData.available_models || [];
    const locked = gwData.locked_models || [];
    if (sel) {
      const prev = sel.value;
      if (models.length) {
        const fmtModel = (m) => {
          const dname = m.display_name || m.id;
          const sub = dname === m.mode_label ? (m.description || '') : (m.mode_label || '');
          return `<option value="${escapeHtml(m.id)}">${escapeHtml(dname)}${sub ? ' - ' + escapeHtml(sub) : ''}</option>`;
        };
        const tierLbl = formatTierLabel(gwData.account_tier);
        sel.innerHTML = `<optgroup label="Model Akun (${escapeHtml(tierLbl)})">${models.map(fmtModel).join('')}</optgroup>`;
        const validIds = models.map((m) => m.id);
        if (validIds.includes(prev)) sel.value = prev;
        else if (validIds.includes(gwData.default_model)) sel.value = gwData.default_model;
      } else {
        sel.innerHTML = '<option value="gemini-auto">Auto - Adapts to your needs</option>';
      }
    }
    syncThinkLevelVisibility();

    const statusBadge = document.getElementById('chatModelStatus');
    if (statusBadge) {
      const tierLbl = formatTierLabel(gwData.account_tier);
      const src = gwData.catalog_source || 'fallback';
      statusBadge.textContent = `Tier: ${tierLbl} · ${models.length} model aktif · ${src}`;
      statusBadge.className = gwData.account_authenticated ? 'pill pill-wrap pill-teal' : 'pill pill-wrap pill-amber';
    }

    const catInfo = document.getElementById('gwCatalogInfo');
    if (catInfo) {
      const unlockedChips = models.map((m) => `<span class="pill pill-teal">${escapeHtml(m.display_name || m.id)}</span>`).join(' ');
      const lockedChips = locked.map((m) => `<span class="pill">${escapeHtml(m.display_name || m.id)} (terkunci)</span>`).join(' ');
      const syncedStr = gwData.catalog_synced_at
        ? new Date(gwData.catalog_synced_at * 1000).toLocaleString()
        : 'belum pernah';
      const warns = Array.isArray(gwData.schema_warnings) ? gwData.schema_warnings : [];
      const warnHtml = warns.length
        ? `<div class="err" style="margin-top:6px;">${warns.map((w) => escapeHtml(w)).join('<br>')}</div>`
        : '';
      catInfo.innerHTML = `
        <div><strong>Tier:</strong> ${escapeHtml(formatTierLabel(gwData.account_tier))} | <strong>Sumber:</strong> ${escapeHtml(gwData.catalog_source || 'fallback')} | <strong>Sync terakhir:</strong> ${escapeHtml(syncedStr)}</div>
        <div style="margin-top:8px;"><strong>Model Aktif (${models.length}):</strong> ${unlockedChips || '-'}</div>
        ${locked.length ? `<div style="margin-top:6px;"><strong>Model Terkunci (${locked.length}):</strong> ${lockedChips}</div>` : ''}
        ${warnHtml}`;
    }

    const warn = gwData.auth_warning || '';
    for (const id of ['chatAuthWarn', 'gwAuthWarn']) {
      const el = document.getElementById(id);
      if (!el) continue;
      if (warn) {
        el.textContent = warn;
        el.classList.remove('hidden');
      } else {
        el.textContent = '';
        el.classList.add('hidden');
      }
    }
  }

  function renderAccessScope(cfg) {
    const sec = (cfg && cfg.security) || {};
    const scope = sec.access_scope || {};
    const modeEl = document.getElementById('scopeModeSelect');
    if (!modeEl) return;
    modeEl.value = scope.mode || 'project';
    document.getElementById('allowedProjectsInput').value = (scope.allowed_projects || []).join('\n');
    document.getElementById('allowedAppsInput').value = (scope.allowed_apps || []).join('\n');
    document.getElementById('requireApprovalSelect').value = String(Boolean(sec.require_approval));
    document.getElementById('approvalTimeoutInput').value = String(sec.approval_timeout_seconds || 30);
    document.getElementById('restrictGlobalGuiCheck').checked = Boolean(scope.restrict_global_gui);
  }

  function renderOnboardingAndTutorial() {
    const accounts = liveState.gateway ? Number(liveState.gateway.accounts_in_pool || 0) : 0;
    const skills = liveState.status ? Number(liveState.status.skills_indexed || 0) : 0;
    const enabledPlugins = liveState.plugins.filter((p) => p.enabled).length;
    const tunnelActive = Boolean(liveState.tunnel && liveState.tunnel.active);
    const scope = (liveState.config && liveState.config.security && liveState.config.security.access_scope) || {};
    const pcAccessOk = scope.mode === 'full' || (Array.isArray(scope.allowed_projects) && scope.allowed_projects.length > 0);

    const checks = [
      { label: lang === 'en' ? 'Daemon Online' : 'Daemon Aktif', ok: Boolean(liveState.status), tab: 'dashboard' },
      { label: pcAccessOk ? (lang === 'en' ? `PC Access: ${scope.mode}` : `Akses PC: ${scope.mode}`) : (lang === 'en' ? 'PC Access: Locked (0 folders)' : 'Akses PC: Terkunci (0 folder)'), ok: pcAccessOk, tab: 'logs' },
      { label: lang === 'en' ? `Cookies (${accounts})` : `Cookie Pool (${accounts})`, ok: accounts > 0, tab: 'gateway' },
      { label: lang === 'en' ? `Skills (${skills})` : `Skill FTS5 (${skills})`, ok: skills > 0, tab: 'skills' },
      { label: lang === 'en' ? `Plugins (${enabledPlugins})` : `Plugin Aktif (${enabledPlugins})`, ok: enabledPlugins > 0, tab: 'tools' },
      { label: tunnelActive ? 'Tunnel MCP: Aktif' : 'Tunnel MCP: Lokal', ok: tunnelActive, tab: 'dashboard' }
    ];
    const readyCount = checks.filter((c) => c.ok).length;
    const pill = document.getElementById('onbSummaryPill');
    pill.textContent = `${readyCount}/${checks.length} ${lang === 'en' ? 'ready' : 'siap'}`;
    pill.className = `pill ${readyCount >= 4 ? 'pill-teal' : 'pill-amber'}`;

    document.getElementById('onbChips').innerHTML = checks.map((c) =>
      `<button type="button" class="chip chip-btn ${c.ok ? 'done' : 'todo'}" data-jump-tab="${c.tab}">${escapeHtml(c.label)}</button>`
    ).join('');

    const steps = lang === 'en' ? [
      { n: 1, title: 'Verify Daemon & Ports', badge: 'Active', ok: true, desc: 'Check doctor status and verify Gateway (:8081), MCP (:8767), and Admin (:8768) are online.', tab: 'dashboard', cta: 'Open Dashboard' },
      { n: 2, title: 'Connect Gemini Web Cookies', badge: accounts > 0 ? `${accounts} account(s)` : 'Needs setup', ok: accounts > 0, desc: 'Paste cookies or use the Chrome extension 1-Click Push so LLM Gateway and Local Chat work.', tab: 'gateway', cta: 'Open Gateway & Cookies' },
      { n: 3, title: 'Enable Plugins (REA, rust-anything)', badge: `${enabledPlugins} enabled`, ok: enabledPlugins > 0, desc: 'Enable external MCP servers and plugin rules in 1 click with Allow or Ask policy.', tab: 'tools', cta: 'Open Plugins & Tools' },
      { n: 4, title: 'Sync & Search Skills (FTS5)', badge: `${skills} indexed`, ok: skills > 0, desc: 'Index local SKILL.md playbooks and invoke them in chat using /skill-name.', tab: 'skills', cta: 'Open Skills' },
      { n: 5, title: 'Expose MCP via Tunnel', badge: tunnelActive ? 'Tunnel Active' : 'Local Only', ok: tunnelActive, desc: 'Choose Tailscale (permanent HTTPS) or Cloudflare Quick Tunnel for remote MCP clients.', tab: 'dashboard', cta: 'Configure Tunnel' },
      { n: 6, title: 'Run Agent & Safety Controls', badge: 'Ready', ok: true, desc: 'Test Local Agent Chat, review Ask approvals, restore Undo snapshots, or trigger Emergency Kill.', tab: 'chat', cta: 'Open Agent Chat' }
    ] : [
      { n: 1, title: 'Pastikan Daemon & Port Aktif', badge: 'Aktif', ok: true, desc: 'Daemon Rust melayani Gateway (:8081), MCP Server (:8767), dan Dashboard Admin (:8768).', tab: 'dashboard', cta: 'Lihat Dasbor' },
      { n: 2, title: 'Hubungkan Cookie Gemini Web', badge: accounts > 0 ? `${accounts} akun aktif` : 'Belum diisi', ok: accounts > 0, desc: 'Tempel string cookie atau pakai ekstensi Chrome 1-Click Push agar Gateway dan Chat Agen berjalan.', tab: 'gateway', cta: 'Buka Gateway & Cookie' },
      { n: 3, title: 'Aktifkan Plugin (REA, rust-anything)', badge: `${enabledPlugins} aktif`, ok: enabledPlugins > 0, desc: 'Aktifkan plugin eksternal dalam 1 klik dengan izin Allow (otomatis) atau Ask (minta persetujuan).', tab: 'tools', cta: 'Buka Plugin & Tool' },
      { n: 4, title: 'Sinkronkan Skill FTS5', badge: `${skills} terindeks`, ok: skills > 0, desc: 'Indeks file SKILL.md dari .agents, .gemini, dan plugin agar bisa dipanggil pakai /nama-skill.', tab: 'skills', cta: 'Buka Skill' },
      { n: 5, title: 'Ekspos MCP lewat Tunnel', badge: tunnelActive ? 'Tunnel Aktif' : 'Lokal Saja', ok: tunnelActive, desc: 'Pilih Tailscale (URL HTTPS permanen) atau Cloudflare (URL sementara) untuk akses MCP jarak jauh.', tab: 'dashboard', cta: 'Atur Tunnel di Dasbor' },
      { n: 6, title: 'Coba Chat Agen & Kontrol Aman', badge: 'Siap', ok: true, desc: 'Jalankan perintah di Chat Agen Lokal, kelola antrean Approval, Undo file, atau Kill Darurat.', tab: 'chat', cta: 'Buka Chat Agen' }
    ];

    document.getElementById('tutorialSteps').innerHTML = steps.map((s) => `
      <article class="card tut-card${s.ok ? ' done' : ''}">
        <div>
          <div class="tut-head">
            <div class="tut-head-title"><span class="tut-step-num">${s.n}</span><h3>${escapeHtml(s.title)}</h3></div>
            <span class="pill ${s.ok ? 'pill-teal' : 'pill-amber'}">${escapeHtml(s.badge)}</span>
          </div>
          <p class="muted" style="margin-top:0.55rem">${escapeHtml(s.desc)}</p>
        </div>
        <div>
          <button type="button" class="btn btn-sm" data-jump-tab="${s.tab}">${escapeHtml(s.cta)}</button>
        </div>
      </article>`).join('');
  }

  function renderTunnel(tun) {
    const badge = document.getElementById('tunnelBadge');
    badge.textContent = tun.active ? `AKTIF (${tun.mode})` : `nonaktif (${tun.mode})`;
    badge.className = `pill ${tun.active ? 'pill-teal' : ''}`;
    if (tun.mode) document.getElementById('tunnelMode').value = tun.mode;
    if (tun.expose) document.getElementById('tunnelExpose').value = tun.expose;
    if (tun.https_port) document.getElementById('tunnelHttpsPort').value = String(tun.https_port);
    document.getElementById('tunnelMcpUrl').value = tun.mcp_url || '';
    document.getElementById('tunnelErr').textContent = tun.error || '';
  }

  function renderJobs(jobs) {
    const box = document.getElementById('jobsList');
    if (!jobs.length) {
      box.innerHTML = `<div class="obsidian-row"><span class="muted">${lang === 'en' ? 'No background jobs running.' : 'Belum ada job latar belakang berjalan.'}</span></div>`;
      return;
    }
    box.innerHTML = jobs.slice(0, 8).map((j) => `
      <div class="obsidian-row">
        <div class="item-main">
          <strong style="color:#ffffff;font-size:0.86rem;">${escapeHtml(j.command)}</strong>
          <div class="muted" style="font-size:0.76rem;">${escapeHtml(j.id)} · ${escapeHtml(j.status)}</div>
        </div>
        <div class="item-actions">
          <span class="pill ${j.status === 'running' ? 'pill-teal' : ''}">${escapeHtml(j.status)}</span>
          ${j.status === 'running' ? `<button type="button" class="btn btn-sm danger" data-stop-job="${escapeHtml(j.id)}">Stop</button>` : ''}
        </div>
      </div>`).join('');
  }

  function renderPlugins() {
    const q = document.getElementById('pluginSearchInput').value.trim().toLowerCase();
    const st = document.getElementById('pluginStatusFilter').value;
    const list = allPluginsCache.filter((p) => {
      if (st === 'enabled' && !p.enabled) return false;
      if (st === 'disabled' && p.enabled) return false;
      if (q && !`${p.id} ${p.name} ${p.description} ${p.source}`.toLowerCase().includes(q)) return false;
      return true;
    });
    const box = document.getElementById('pluginsList');
    if (!list.length) {
      box.innerHTML = `<div class="empty-box">Tidak ada plugin yang cocok dengan filter saat ini.</div>`;
      return;
    }
    box.innerHTML = list.map((p) => {
      const statusPill = p.enabled ? '<span class="pill pill-teal">AKTIF</span>' : '<span class="pill">nonaktif</span>';
      const kindPill = p.has_mcp ? `<span class="pill pill-cobalt">MCP (${p.tool_count} tool)</span>` : '<span class="pill pill-amber">skills/rules</span>';
      const actions = p.enabled
        ? `<button type="button" class="btn btn-sm danger" data-disable-plugin="${escapeHtml(p.id)}">Nonaktifkan</button>`
        : `<button type="button" class="btn btn-sm primary" data-enable-plugin="${escapeHtml(p.id)}" data-policy="allow">Aktifkan (Allow)</button>
           <button type="button" class="btn btn-sm" data-enable-plugin="${escapeHtml(p.id)}" data-policy="ask">Aktifkan (Ask)</button>`;
      return `<div class="item-row">
        <div class="item-main">
          <div class="row wrap"><strong>${escapeHtml(p.name)}</strong> ${statusPill} ${kindPill} <span class="pill">${escapeHtml(p.source)}</span></div>
          <div class="muted">${escapeHtml(p.description || p.id)}</div>
        </div>
        <div class="item-actions">${actions}</div>
      </div>`;
    }).join('');
  }

  function renderCustomMcp(servers) {
    const box = document.getElementById('customMcpList');
    if (!servers.length) {
      box.innerHTML = '<div class="empty-box">Belum ada server MCP custom tersimpan di mcp_servers.json.</div>';
      return;
    }
    box.innerHTML = servers.map((s) => `
      <div class="item-row">
        <div class="item-main">
          <strong>${escapeHtml(s.id)}</strong> <span class="pill">${escapeHtml(s.transport)}</span>
          <div class="muted mono">${escapeHtml(s.transport === 'http' ? s.url : `${s.command} ${(s.args || []).join(' ')}`)}</div>
        </div>
        <button type="button" class="btn btn-sm danger" data-del-mcp="${escapeHtml(s.id)}">Hapus</button>
      </div>`).join('');
  }

  function populateToolCategories(tools) {
    const sel = document.getElementById('toolCatFilter');
    const prev = sel.value;
    const cats = Array.from(new Set(tools.map((t) => t.category))).sort();
    sel.innerHTML = '<option value="all">Semua Kategori</option>' + cats.map((c) => `<option value="${escapeHtml(c)}">${escapeHtml(c)}</option>`).join('');
    if (cats.includes(prev)) sel.value = prev;
  }

  function renderTools() {
    const q = document.getElementById('toolSearchInput').value.trim().toLowerCase();
    const cat = document.getElementById('toolCatFilter').value;
    const filtered = allToolsCache.filter((t) => {
      if (cat !== 'all' && t.category !== cat) return false;
      if (q && !`${t.name} ${t.category}`.toLowerCase().includes(q)) return false;
      return true;
    });
    const box = document.getElementById('toolsList');
    if (!filtered.length) {
      box.innerHTML = '<div class="empty-box">Tidak ada tool yang cocok dengan pencarian.</div>';
      return;
    }
    box.innerHTML = filtered.slice(0, 120).map((t) => {
      const riskTone = t.risk_tier === 'destructive' ? 'pill-rose' : (t.risk_tier === 'mutating' ? 'pill-amber' : 'pill-teal');
      return `<div class="item-row">
        <div class="item-main">
          <strong>${escapeHtml(t.name)}</strong>
          <span class="pill">${escapeHtml(t.category)}</span>
          <span class="pill ${riskTone}">${escapeHtml(t.risk_tier)}</span>
        </div>
        <select class="w-xs" data-tool-policy="${escapeHtml(t.name)}" aria-label="Kebijakan ${escapeHtml(t.name)}">
          <option value="allow" ${t.policy === 'allow' ? 'selected' : ''}>allow</option>
          <option value="ask" ${t.policy === 'ask' ? 'selected' : ''}>ask</option>
          <option value="deny" ${t.policy === 'deny' ? 'selected' : ''}>deny</option>
        </select>
      </div>`;
    }).join('');
  }

  function renderApprovals(list) {
    const box = document.getElementById('approvalsList');
    if (!list.length) {
      box.innerHTML = '<div class="empty-box">Tidak ada permintaan persetujuan. Tool berstatus ask akan muncul di sini saat dipanggil.</div>';
      return;
    }
    box.innerHTML = list.map((a) => `
      <div class="item-row">
        <div class="item-main">
          <strong>${escapeHtml(a.tool_name)}</strong> <span class="pill ${a.status === 'pending' ? 'pill-amber' : ''}">${escapeHtml(a.status)}</span>
          <div class="muted mono">${escapeHtml((a.args_json || '').slice(0, 160))}</div>
        </div>
        ${a.status === 'pending' ? `
          <div class="item-actions">
            <button type="button" class="btn btn-sm primary" data-decide-id="${escapeHtml(a.id)}" data-approve="true">Setujui</button>
            <button type="button" class="btn btn-sm danger" data-decide-id="${escapeHtml(a.id)}" data-approve="false">Tolak</button>
          </div>` : ''}
      </div>`).join('');
  }

  function renderUndo(snaps) {
    const box = document.getElementById('undoList');
    if (!snaps.length) {
      box.innerHTML = '<div class="empty-box">Belum ada snapshot file. Perubahan lewat write_file atau edit_file tercatat otomatis di sini.</div>';
      return;
    }
    box.innerHTML = snaps.map((u) => `
      <div class="item-row">
        <div class="item-main">
          <strong>${escapeHtml(u.tool_name)}</strong>
          <div class="muted mono">${escapeHtml(u.target_path)}</div>
        </div>
        <button type="button" class="btn btn-sm" data-restore-id="${escapeHtml(u.id)}">Pulihkan</button>
      </div>`).join('');
  }

  function renderAuditLogs() {
    const q = document.getElementById('auditFilterInput').value.trim().toLowerCase();
    const list = auditEventsCache.filter((e) => !q || `${e.action} ${e.detail} ${e.actor}`.toLowerCase().includes(q));
    const box = document.getElementById('auditBox');
    if (!list.length) {
      box.innerHTML = '<div class="empty-box">Belum ada aktivitas audit yang cocok.</div>';
      return;
    }
    box.innerHTML = list.slice(0, 60).map((e) => `
      <div class="item-row">
        <div class="item-main">
          <strong>${escapeHtml(e.action)}</strong> <span class="pill">${escapeHtml(e.actor || 'system')}</span>
          <div class="muted mono">${escapeHtml(e.detail)}</div>
        </div>
      </div>`).join('');
  }

  // Event delegation for dynamic controls
  document.addEventListener('click', async (ev) => {
    const jump = ev.target.closest('[data-jump-tab]');
    if (jump) { switchTab(jump.getAttribute('data-jump-tab')); return; }

    const stopJob = ev.target.closest('[data-stop-job]');
    if (stopJob) {
      const id = stopJob.getAttribute('data-stop-job');
      const res = await api(`/api/jobs/${encodeURIComponent(id)}/stop`, { method: 'POST' });
      showToast(res.ok ? `Job ${id} dihentikan` : 'Gagal menghentikan job', res.ok ? 'ok' : 'err');
      refreshAll();
      return;
    }

    const enPlug = ev.target.closest('[data-enable-plugin]');
    if (enPlug) {
      const id = enPlug.getAttribute('data-enable-plugin');
      const policy = enPlug.getAttribute('data-policy') || 'allow';
      enPlug.disabled = true;
      const res = await api(`/api/plugins/${encodeURIComponent(id)}/enable`, {
        method: 'POST', body: JSON.stringify({ policy })
      });
      if (!res.ok) showToast(res.data.error || 'Gagal mengaktifkan plugin', 'err');
      else if (res.data.error) showToast(`Plugin ${id} aktif dengan peringatan: ${res.data.error}`, 'info');
      else showToast(`Plugin ${id} aktif (${res.data.tools_synced || 0} tool tersinkron)`, 'ok');
      refreshAll();
      return;
    }

    const disPlug = ev.target.closest('[data-disable-plugin]');
    if (disPlug) {
      const id = disPlug.getAttribute('data-disable-plugin');
      disPlug.disabled = true;
      const res = await api(`/api/plugins/${encodeURIComponent(id)}/disable`, { method: 'POST' });
      showToast(res.ok ? `Plugin ${id} dinonaktifkan` : 'Gagal menonaktifkan plugin', res.ok ? 'ok' : 'err');
      refreshAll();
      return;
    }

    const delMcp = ev.target.closest('[data-del-mcp]');
    if (delMcp) {
      const id = delMcp.getAttribute('data-del-mcp');
      const res = await api(`/api/mcp-servers/${encodeURIComponent(id)}`, { method: 'DELETE' });
      showToast(res.ok ? `Server MCP ${id} dihapus` : 'Gagal menghapus server MCP', res.ok ? 'ok' : 'err');
      refreshAll();
      return;
    }

    const decide = ev.target.closest('[data-decide-id]');
    if (decide) {
      const id = decide.getAttribute('data-decide-id');
      const approve = decide.getAttribute('data-approve') === 'true';
      const res = await api(`/api/approvals/${encodeURIComponent(id)}`, {
        method: 'POST', body: JSON.stringify({ approve })
      });
      showToast(res.ok ? (approve ? 'Permintaan disetujui' : 'Permintaan ditolak') : 'Gagal memproses approval', res.ok ? 'ok' : 'err');
      refreshAll();
      return;
    }

    const restore = ev.target.closest('[data-restore-id]');
    if (restore) {
      const id = restore.getAttribute('data-restore-id');
      const res = await api(`/api/undo/${encodeURIComponent(id)}`, { method: 'POST' });
      showToast(res.ok ? (res.data.message || 'File berhasil dipulihkan') : (res.data.error || 'Gagal memulihkan file'), res.ok ? 'ok' : 'err');
      refreshAll();
      return;
    }

    const viewSkill = ev.target.closest('[data-view-skill]');
    if (viewSkill) {
      const name = viewSkill.getAttribute('data-view-skill');
      const res = await api(`/api/skills/${encodeURIComponent(name)}`);
      if (!res.ok) { showToast(res.data.error || 'Gagal memuat skill', 'err'); return; }
      openModal(
        `Skill: ${res.data.name}`,
        `<p class="muted">${escapeHtml(res.data.description || '')}</p><pre class="mono" style="background:var(--bg);padding:0.85rem;border-radius:8px;border:1px solid var(--border)">${escapeHtml(res.data.body || '')}</pre>`
      );
      return;
    }

    const useSkill = ev.target.closest('[data-use-skill]');
    if (useSkill) {
      const name = useSkill.getAttribute('data-use-skill');
      switchTab('chat');
      const inp = document.getElementById('chatInput');
      inp.value = `/${name} `;
      inp.focus();
      return;
    }

    const starter = ev.target.closest('#chatStarterChips [data-prompt]');
    if (starter) {
      const inp = document.getElementById('chatInput');
      inp.value = starter.getAttribute('data-prompt');
      inp.focus();
    }
  });

  document.addEventListener('change', async (ev) => {
    const polSel = ev.target.closest('[data-tool-policy]');
    if (!polSel) return;
    const name = polSel.getAttribute('data-tool-policy');
    const policy = polSel.value;
    const res = await api('/api/tools/policy', { method: 'PUT', body: JSON.stringify({ name, policy }) });
    showToast(res.ok ? `Policy ${name} -> ${policy}` : (res.data.error || 'Gagal ubah policy'), res.ok ? 'ok' : 'err');
  });

  // Static listeners
  document.querySelectorAll('#sidebarNav .nav').forEach((btn) => {
    btn.addEventListener('click', () => switchTab(btn.dataset.tab));
  });
  document.querySelectorAll('.top-pill-btn').forEach((btn) => {
    btn.addEventListener('click', () => switchTab(btn.dataset.topTab));
  });

  document.getElementById('mobileMenuBtn').addEventListener('click', () => {
    const sb = document.getElementById('sidebarNav');
    const open = sb.classList.toggle('drawer-open');
    document.getElementById('drawerBackdrop').classList.toggle('hidden', !open);
    document.getElementById('mobileMenuBtn').setAttribute('aria-expanded', String(open));
  });
  document.getElementById('drawerBackdrop').addEventListener('click', closeMobileDrawer);

  document.getElementById('collapseSidebarBtn').addEventListener('click', () => {
    const layout = document.getElementById('appLayout');
    const collapsed = layout.classList.toggle('sidebar-collapsed');
    document.body.classList.toggle('sidebar-collapsed', collapsed);
    document.getElementById('collapseSidebarBtn').setAttribute('aria-expanded', String(!collapsed));
  });

  const acctSwBtn = document.getElementById('acctSwitcherBtn');
  if (acctSwBtn) {
    acctSwBtn.addEventListener('click', (e) => {
      e.stopPropagation();
      const dd = document.getElementById('acctDropdown');
      const open = dd.classList.toggle('hidden') === false;
      acctSwBtn.setAttribute('aria-expanded', String(open));
    });
  }
  document.addEventListener('click', (e) => {
    if (!e.target.closest('.acct-switcher')) closeAccountDropdown();
  });

  document.getElementById('modalCloseBtn').addEventListener('click', closeModal);
  document.getElementById('appModal').addEventListener('click', (e) => {
    if (e.target.id === 'appModal') closeModal();
  });
  document.addEventListener('keydown', (e) => {
    const modal = document.getElementById('appModal');
    const modalOpen = modal && !modal.classList.contains('hidden');
    if (e.key === 'Escape') {
      closeModal();
      closeMobileDrawer();
      closeAccountDropdown();
      return;
    }
    if (e.key === 'Tab' && modalOpen) {
      const focusables = Array.from(
        modal.querySelectorAll('a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])')
      ).filter((el) => el.offsetParent !== null);
      if (!focusables.length) return;
      const first = focusables[0];
      const last = focusables[focusables.length - 1];
      if (e.shiftKey) {
        if (document.activeElement === first || !modal.contains(document.activeElement)) {
          e.preventDefault();
          last.focus();
        }
      } else if (document.activeElement === last || !modal.contains(document.activeElement)) {
        e.preventDefault();
        first.focus();
      }
    }
  });

  document.getElementById('toggleTokenBtn').addEventListener('click', () => {
    const inp = document.getElementById('tokenInput');
    const isPass = inp.type === 'password';
    inp.type = isPass ? 'text' : 'password';
    document.getElementById('toggleTokenBtn').textContent = isPass ? t('btn_hide') : t('btn_show');
  });

  document.getElementById('themeBtn').addEventListener('click', () => {
    applyTheme(document.body.classList.contains('dark') ? 'light' : 'dark');
  });
  document.getElementById('loginThemeBtn').addEventListener('click', () => {
    applyTheme(document.body.classList.contains('dark') ? 'light' : 'dark');
  });
  document.getElementById('langBtn').addEventListener('click', () => applyLang(lang === 'id' ? 'en' : 'id'));
  document.getElementById('loginLangBtn').addEventListener('click', () => applyLang(lang === 'id' ? 'en' : 'id'));
  const refreshAllBtn = document.getElementById('refreshAllBtn');
  if (refreshAllBtn) {
    refreshAllBtn.addEventListener('click', async () => {
      refreshAllBtn.disabled = true;
      refreshAllBtn.classList.add('is-spinning');
      try {
        await refreshAll();
        showToast('Data diperbarui', 'ok');
      } finally {
        refreshAllBtn.disabled = false;
        refreshAllBtn.classList.remove('is-spinning');
      }
    });
  }

  document.getElementById('loginForm').addEventListener('submit', async (e) => {
    e.preventDefault();
    const btn = document.getElementById('loginSubmitBtn');
    const errEl = document.getElementById('loginErr');
    errEl.textContent = '';
    btn.disabled = true;
    const token = document.getElementById('tokenInput').value;
    const totp = document.getElementById('totpInput').value;
    const res = await api('/api/login', { method: 'POST', body: JSON.stringify({ token, totp }) });
    btn.disabled = false;
    if (res.ok) {
      csrfToken = res.data.csrf_token || '';
      showApp();
    } else {
      errEl.textContent = (res.data && res.data.error) || 'Login gagal. Periksa kembali token admin.';
    }
  });

  document.getElementById('logoutBtn').addEventListener('click', async () => {
    await api('/api/logout', { method: 'POST' });
    showLogin();
  });

  document.getElementById('emergencyBtn').addEventListener('click', () => {
    openModal(
      'Konfirmasi Kill Darurat',
      '<p>Tindakan ini akan memutar ulang token MCP &amp; Admin serta menghentikan semua job latar belakang yang sedang berjalan.</p>',
      '<button type="button" id="confirmKillCancel" class="btn">Batal</button><button type="button" id="confirmKillGo" class="btn danger">Ya, Putar Token &amp; Hentikan Job</button>'
    );
    document.getElementById('confirmKillCancel').addEventListener('click', closeModal);
    document.getElementById('confirmKillGo').addEventListener('click', async () => {
      const res = await api('/api/control/emergency', { method: 'POST' });
      closeModal();
      if (res.ok) {
        showToast('Token diputar ulang dan semua job dihentikan', 'ok');
        showLogin();
      } else {
        showToast('Gagal menjalankan kill darurat', 'err');
      }
    });
  });

  document.getElementById('tunnelStartBtn').addEventListener('click', async () => {
    const btn = document.getElementById('tunnelStartBtn');
    btn.disabled = true;
    const mode = document.getElementById('tunnelMode').value;
    const expose = document.getElementById('tunnelExpose').value;
    const https_port = parseInt(document.getElementById('tunnelHttpsPort').value, 10);
    const res = await api('/api/tunnel/start', {
      method: 'POST', body: JSON.stringify({ mode, expose, https_port })
    });
    btn.disabled = false;
    if (res.ok) {
      renderTunnel(res.data);
      liveState.tunnel = res.data;
      renderOnboardingAndTutorial();
      showToast(res.data.active ? 'Tunnel MCP aktif' : (res.data.error || 'Tunnel diperbarui'), res.data.active ? 'ok' : 'err');
    } else {
      document.getElementById('tunnelErr').textContent = res.data.error || 'Gagal menyalakan tunnel';
    }
  });

  document.getElementById('tunnelStopBtn').addEventListener('click', async () => {
    const res = await api('/api/tunnel/stop', { method: 'POST' });
    if (res.ok) {
      renderTunnel(res.data);
      liveState.tunnel = res.data;
      renderOnboardingAndTutorial();
      showToast('Tunnel dihentikan', 'info');
    }
  });

  document.getElementById('copyTunnelUrlBtn').addEventListener('click', () => copyText(document.getElementById('tunnelMcpUrl').value, 'URL Tunnel MCP'));
  document.getElementById('copyCliBtn').addEventListener('click', () => copyText(document.getElementById('cliCheatSheet').textContent, 'Perintah CLI'));
  document.getElementById('copyGwBtn').addEventListener('click', () => copyText(document.getElementById('gwSnippet').textContent, 'Contoh curl Gateway'));

  document.getElementById('syncPluginsBtn').addEventListener('click', async () => {
    const btn = document.getElementById('syncPluginsBtn');
    btn.disabled = true;
    const res = await api('/api/plugins/sync', { method: 'POST' });
    btn.disabled = false;
    showToast(res.ok ? 'Semua plugin tersinkron' : 'Gagal menyinkronkan plugin', res.ok ? 'ok' : 'err');
    refreshAll();
  });

  document.getElementById('customMcpForm').addEventListener('submit', async (e) => {
    e.preventDefault();
    const id = document.getElementById('mcpId').value.trim();
    const transport = document.getElementById('mcpTransport').value;
    const target = document.getElementById('mcpCmdOrUrl').value.trim();
    const argsRaw = document.getElementById('mcpArgs').value.trim();
    const payload = {
      id,
      name: id,
      transport,
      command: transport === 'stdio' ? target : '',
      args: transport === 'stdio' && argsRaw ? argsRaw.split(/\s+/) : [],
      url: transport === 'http' ? target : '',
      enabled: true
    };
    const res = await api('/api/mcp-servers', { method: 'POST', body: JSON.stringify(payload) });
    if (res.ok) {
      showToast(`Server MCP ${id} ditambahkan`, 'ok');
      e.target.reset();
      refreshAll();
    } else {
      showToast(res.data.error || 'Gagal menambah server MCP', 'err');
    }
  });

  const REA_CORE_TOOLS = [
    'rea__analyze_function',
    'rea__analyze_javascript_application',
    'rea__analyze_web_bundle',
    'rea__binary_overview',
    'rea__capture_web_screenshot',
    'rea__decompile_all',
    'rea__discover_webmcp_tools',
    'rea__export_web_scripts',
    'rea__inspect_api_contract',
    'rea__inspect_web_event_listeners',
    'rea__inspect_web_network_capture',
    'rea__inspect_web_page',
    'rea__list_browser_targets',
    'rea__list_strings',
    'rea__open_binary',
    'rea__recover_javascript_sources',
    'rea__search_strings'
  ];

  async function setReaPreset(fullMode) {
    if (!liveState.config) {
      showToast('Konfigurasi belum dimuat', 'err');
      return;
    }
    const nextCfg = JSON.parse(JSON.stringify(liveState.config));
    nextCfg.security = nextCfg.security || {};
    const tp = nextCfg.security.tool_policy || {};
    for (const k of Object.keys(tp)) {
      if (k.startsWith('rea__')) delete tp[k];
    }
    if (fullMode) {
      tp['rea__*'] = 'allow';
    } else {
      tp['rea__*'] = 'deny';
      for (const name of REA_CORE_TOOLS) tp[name] = 'allow';
    }
    nextCfg.security.tool_policy = tp;
    const res = await api('/api/config', { method: 'PUT', body: JSON.stringify(nextCfg) });
    if (res.ok) {
      showToast(fullMode ? 'REA Penuh (263 tool) aktif' : 'REA Ringkas (17 tool inti) aktif', 'ok');
      refreshAll();
    } else {
      showToast((res.data && res.data.error) || 'Gagal mengubah preset REA', 'err');
    }
  }

  document.getElementById('reaCompactBtn').addEventListener('click', () => setReaPreset(false));
  document.getElementById('reaFullBtn').addEventListener('click', () => setReaPreset(true));

  document.getElementById('pluginSearchInput').addEventListener('input', renderPlugins);
  document.getElementById('pluginStatusFilter').addEventListener('change', renderPlugins);
  document.getElementById('toolSearchInput').addEventListener('input', renderTools);
  document.getElementById('toolCatFilter').addEventListener('change', renderTools);
  document.getElementById('auditFilterInput').addEventListener('input', renderAuditLogs);

  document.getElementById('saveCookiesBtn').addEventListener('click', async () => {
    const btn = document.getElementById('saveCookiesBtn');
    const raw = document.getElementById('cookieInput').value.trim();
    if (!raw) { showToast('Isi cookie terlebih dahulu', 'err'); return; }
    btn.disabled = true;
    const res = await api('/api/gateway/cookies', { method: 'POST', body: JSON.stringify({ raw }) });
    btn.disabled = false;
    showToast(res.ok ? `Cookie pool diperbarui (${res.data.accounts} akun)` : (res.data.error || 'Gagal menyimpan cookie'), res.ok ? 'ok' : 'err');
    refreshAll();
  });

  document.getElementById('skillSyncBtn').addEventListener('click', async () => {
    const btn = document.getElementById('skillSyncBtn');
    btn.disabled = true;
    const res = await api('/api/skills/sync', { method: 'POST' });
    btn.disabled = false;
    showToast(res.ok ? `Sinkronisasi selesai: ${res.data.total} skill` : 'Sinkronisasi skill gagal', res.ok ? 'ok' : 'err');
    refreshAll();
  });

  document.getElementById('skillSearchForm').addEventListener('submit', async (e) => {
    e.preventDefault();
    const q = encodeURIComponent(document.getElementById('skillQuery').value.trim());
    const box = document.getElementById('skillResults');
    box.innerHTML = '<div class="empty-box">Mencari skill...</div>';
    const res = await api(`/api/skills/search?q=${q}&limit=15`);
    const hits = (res.ok && res.data.hits) || [];
    if (!hits.length) {
      box.innerHTML = '<div class="empty-box">Tidak ditemukan skill yang cocok. Coba kata kunci lain atau klik Sinkronkan Skill.</div>';
      return;
    }
    box.innerHTML = hits.map((h) => `
      <div class="item-row">
        <div class="item-main">
          <strong>${escapeHtml(h.name)}</strong>
          <span class="pill pill-teal">${escapeHtml(h.trust_tier)}</span>
          <span class="pill">${escapeHtml(h.root_kind || '')}</span>
          <div class="muted">${escapeHtml(h.description)}</div>
        </div>
        <div class="item-actions">
          <button type="button" class="btn btn-sm" data-view-skill="${escapeHtml(h.name)}">Lihat Isi</button>
          <button type="button" class="btn btn-sm primary" data-use-skill="${escapeHtml(h.name)}">Pakai di Chat</button>
        </div>
      </div>`).join('');
  });

  document.getElementById('saveMemoryBtn').addEventListener('click', async () => {
    const res = await api('/api/memory', { method: 'PUT', body: JSON.stringify({ content: document.getElementById('memoryEditor').value }) });
    showToast(res.ok ? 'memory.md disimpan' : (res.data.error || 'Gagal menyimpan memory.md'), res.ok ? 'ok' : 'err');
  });

  document.getElementById('saveRulesBtn').addEventListener('click', async () => {
    const res = await api('/api/agent-rules', { method: 'PUT', body: JSON.stringify({ content: document.getElementById('rulesEditor').value }) });
    showToast(res.ok ? 'AGENT_RULES.md disimpan' : (res.data.error || 'Gagal menyimpan AGENT_RULES.md'), res.ok ? 'ok' : 'err');
  });

  document.getElementById('saveScopeBtn').addEventListener('click', async () => {
    const statusEl = document.getElementById('scopeStatus');
    if (!liveState.config) {
      statusEl.textContent = 'Konfigurasi belum dimuat.';
      return;
    }
    const nextCfg = JSON.parse(JSON.stringify(liveState.config));
    const lines = (id) => document.getElementById(id).value.split(/\r?\n/).map((s) => s.trim()).filter(Boolean);
    nextCfg.security = nextCfg.security || {};
    nextCfg.security.access_scope = {
      mode: document.getElementById('scopeModeSelect').value,
      allowed_projects: lines('allowedProjectsInput'),
      allowed_apps: lines('allowedAppsInput'),
      restrict_global_gui: document.getElementById('restrictGlobalGuiCheck').checked
    };
    nextCfg.security.require_approval = document.getElementById('requireApprovalSelect').value === 'true';
    const timeoutVal = parseInt(document.getElementById('approvalTimeoutInput').value, 10);
    nextCfg.security.approval_timeout_seconds = Number.isFinite(timeoutVal) ? Math.max(5, Math.min(300, timeoutVal)) : 30;

    const btn = document.getElementById('saveScopeBtn');
    btn.disabled = true;
    const res = await api('/api/config', { method: 'PUT', body: JSON.stringify(nextCfg) });
    btn.disabled = false;
    if (res.ok) {
      statusEl.textContent = 'Tersimpan.';
      showToast('Akses PC & keamanan diperbarui', 'ok');
      refreshAll();
    } else {
      statusEl.textContent = (res.data && res.data.error) || 'Gagal menyimpan akses PC';
      showToast(statusEl.textContent, 'err');
    }
  });

  document.getElementById('formatConfigBtn').addEventListener('click', () => {
    const errEl = document.getElementById('configErr');
    try {
      const parsed = JSON.parse(document.getElementById('configEditor').value);
      document.getElementById('configEditor').value = JSON.stringify(parsed, null, 2);
      errEl.textContent = '';
      showToast('JSON dirapikan', 'ok');
    } catch (e) {
      errEl.textContent = 'Format JSON tidak valid: ' + e.message;
    }
  });

  document.getElementById('saveConfigBtn').addEventListener('click', async () => {
    const errEl = document.getElementById('configErr');
    let parsed;
    try {
      parsed = JSON.parse(document.getElementById('configEditor').value);
    } catch (e) {
      errEl.textContent = 'JSON tidak valid: ' + e.message;
      return;
    }
    const res = await api('/api/config', { method: 'PUT', body: JSON.stringify(parsed) });
    if (res.ok) {
      errEl.textContent = '';
      showToast('config.json disimpan', 'ok');
      refreshAll();
    } else {
      errEl.textContent = (res.data && res.data.error) || 'Validasi config gagal';
    }
  });

  async function syncAccountModels(btn) {
    if (btn) btn.disabled = true;
    const res = await api('/api/gateway/models/sync', { method: 'POST' });
    if (btn) btn.disabled = false;
    if (res.ok) {
      const count = (res.data.available_models || []).length;
      showToast(`Model disinkronkan (${formatTierLabel(res.data.account_tier)}, ${count} aktif)`, 'ok');
      const gw = await api('/api/gateway/status');
      if (gw.ok) {
        liveState.gateway = gw.data;
        renderChatModels(gw.data);
      }
    } else {
      showToast((res.data && res.data.error) || 'Gagal sinkronisasi model akun', 'err');
    }
  }

  for (const btnId of ['chatSyncModelsBtn', 'gwSyncModelsBtn']) {
    const el = document.getElementById(btnId);
    if (el) el.addEventListener('click', () => syncAccountModels(el));
  }

  const mcpExposureEl = document.getElementById('mcpExposureSelect');
  if (mcpExposureEl) {
    mcpExposureEl.addEventListener('change', async () => {
      const mode = mcpExposureEl.value;
      const res = await api('/api/mcp/exposure-mode', {
        method: 'PUT',
        body: JSON.stringify({ mode })
      });
      if (res.ok) {
        showToast(`Mode MCP diubah ke ${mode} (${res.data.tools_exposed_mcp} tool diekspos)`, 'ok');
      } else {
        showToast((res.data && res.data.error) || 'Gagal mengubah mode eksposur MCP', 'err');
      }
    });
  }

  document.getElementById('chatModel').addEventListener('change', syncThinkLevelVisibility);

  const statusPillBtn = document.getElementById('statusPill');
  if (statusPillBtn) {
    statusPillBtn.addEventListener('click', async () => {
      const res = await api('/api/changelog');
      if (!res.ok) {
        showToast((res.data && res.data.error) || 'Gagal memuat changelog', 'err');
        return;
      }
      const ver = (res.data && res.data.version) || (liveState.status && liveState.status.version) || '';
      const md = (res.data && res.data.changelog) || 'Belum ada catatan perubahan.';
      openModal(`Changelog Gemini Omni (v${ver})`, `<div class="msg-md">${renderChatMarkdown(md)}</div>`);
    });
  }

  const MAX_CHAT_FILES = 6;
  const MAX_CHAT_FILE_BYTES = 15 * 1024 * 1024;
  let pendingChatFiles = [];

  function formatFileBytes(bytes) {
    const n = Number(bytes || 0);
    if (n < 1024) return `${n} B`;
    if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
    return `${(n / (1024 * 1024)).toFixed(2)} MB`;
  }

  function fileBadgeLabel(name, mime) {
    const ext = String(name || '').includes('.') ? String(name).split('.').pop().toUpperCase().slice(0, 5) : '';
    if (ext) return ext;
    if (String(mime || '').startsWith('image/')) return 'IMG';
    return 'FILE';
  }

  function readFileAsDataUrl(file) {
    return new Promise((resolve, reject) => {
      const reader = new FileReader();
      reader.onload = () => resolve(String(reader.result || ''));
      reader.onerror = () => reject(new Error(`Gagal membaca file ${file.name}`));
      reader.readAsDataURL(file);
    });
  }

  function renderChatAttachments() {
    const bar = document.getElementById('chatAttachmentsBar');
    if (!bar) return;
    if (!pendingChatFiles.length) {
      bar.innerHTML = '';
      bar.classList.add('hidden');
      return;
    }
    bar.classList.remove('hidden');
    bar.innerHTML = pendingChatFiles.map((f) => {
      const thumb = f.isImage && f.dataUrl
        ? `<img src="${escapeHtml(f.dataUrl)}" alt="" class="chat-attach-thumb">`
        : `<span class="chat-attach-icon">${escapeHtml(fileBadgeLabel(f.name, f.mime_type))}</span>`;
      return `
        <div class="chat-attach-chip" title="${escapeHtml(f.name)} (${escapeHtml(f.mime_type || 'file')}, ${escapeHtml(formatFileBytes(f.size_bytes))})">
          ${thumb}
          <span class="chat-attach-meta">
            <span class="chat-attach-name">${escapeHtml(f.name)}</span>
            <span class="chat-attach-size">${escapeHtml(formatFileBytes(f.size_bytes))}</span>
          </span>
          <button type="button" class="chat-attach-remove" data-remove-chat-file="${escapeHtml(f.id)}" aria-label="Hapus ${escapeHtml(f.name)}">&times;</button>
        </div>`;
    }).join('');
  }

  async function addChatFiles(fileList) {
    const incoming = Array.from(fileList || []);
    if (!incoming.length) return;
    for (const file of incoming) {
      if (pendingChatFiles.length >= MAX_CHAT_FILES) {
        showToast(`Maksimal ${MAX_CHAT_FILES} file per pesan`, 'err');
        break;
      }
      if (file.size <= 0) {
        showToast(`File ${file.name} kosong`, 'err');
        continue;
      }
      if (file.size > MAX_CHAT_FILE_BYTES) {
        showToast(`File ${file.name} melebihi batas 15 MB`, 'err');
        continue;
      }
      try {
        const dataUrl = await readFileAsDataUrl(file);
        const commaIdx = dataUrl.indexOf(',');
        const b64 = commaIdx >= 0 ? dataUrl.slice(commaIdx + 1) : dataUrl;
        const mime = file.type || '';
        pendingChatFiles.push({
          id: `${Date.now()}_${Math.random().toString(36).slice(2, 8)}`,
          name: file.name || 'attachment.bin',
          mime_type: mime,
          size_bytes: file.size,
          data_base64: b64,
          dataUrl,
          isImage: mime.startsWith('image/')
        });
      } catch (err) {
        showToast(err.message || `Gagal memuat ${file.name}`, 'err');
      }
    }
    renderChatAttachments();
  }

  const chatAttachBtn = document.getElementById('chatAttachBtn');
  const chatFileInput = document.getElementById('chatFileInput');
  const chatAttachmentsBar = document.getElementById('chatAttachmentsBar');
  const chatCardEl = document.getElementById('chatCard');
  const chatInputEl = document.getElementById('chatInput');

  if (chatAttachBtn && chatFileInput) {
    chatAttachBtn.addEventListener('click', () => chatFileInput.click());
    chatFileInput.addEventListener('change', async () => {
      await addChatFiles(chatFileInput.files);
      chatFileInput.value = '';
    });
  }
  if (chatAttachmentsBar) {
    chatAttachmentsBar.addEventListener('click', (ev) => {
      const rm = ev.target.closest('[data-remove-chat-file]');
      if (!rm) return;
      const id = rm.getAttribute('data-remove-chat-file');
      pendingChatFiles = pendingChatFiles.filter((f) => f.id !== id);
      renderChatAttachments();
    });
  }
  if (chatCardEl) {
    ['dragenter', 'dragover'].forEach((evName) => {
      chatCardEl.addEventListener(evName, (ev) => {
        ev.preventDefault();
        chatCardEl.classList.add('chat-drop-active');
      });
    });
    ['dragleave', 'drop'].forEach((evName) => {
      chatCardEl.addEventListener(evName, (ev) => {
        ev.preventDefault();
        if (evName === 'drop' && ev.dataTransfer && ev.dataTransfer.files && ev.dataTransfer.files.length) {
          addChatFiles(ev.dataTransfer.files);
        }
        chatCardEl.classList.remove('chat-drop-active');
      });
    });
  }
  if (chatInputEl) {
    chatInputEl.addEventListener('paste', (ev) => {
      const items = ev.clipboardData && ev.clipboardData.files;
      if (items && items.length) {
        addChatFiles(items);
      }
    });
  }

  document.getElementById('chatForm').addEventListener('submit', async (e) => {
    e.preventDefault();
    const promptEl = document.getElementById('chatInput');
    const sendBtn = document.getElementById('chatSendBtn');
    const prompt = promptEl.value.trim();
    const baseModel = document.getElementById('chatModel').value.trim() || (liveState.gateway && liveState.gateway.default_model) || 'gemini-4-neon';
    const thinkEl = document.getElementById('chatThinkLevel');
    const model = (thinkEl && !thinkEl.classList.contains('hidden') && thinkEl.value)
      ? `${baseModel}@think=${thinkEl.value}`
      : baseModel;
    const attachedFiles = pendingChatFiles.slice();
    if (!prompt && !attachedFiles.length) return;

    const log = document.getElementById('chatLog');
    const empty = log.querySelector('.empty-box');
    if (empty) empty.remove();

    const attachBadgesHtml = attachedFiles.length
      ? `<div class="msg-attachments">${attachedFiles.map((f) => `<span class="msg-attach-badge">${escapeHtml(fileBadgeLabel(f.name, f.mime_type))} · ${escapeHtml(f.name)} (${escapeHtml(formatFileBytes(f.size_bytes))})</span>`).join('')}</div>`
      : '';
    const displayPrompt = prompt || '(Mengirim file terlampir)';
    log.innerHTML += `<div class="msg msg-user"><strong>Anda:</strong> ${escapeHtml(displayPrompt)}${attachBadgesHtml}</div>`;
    promptEl.value = '';
    pendingChatFiles = [];
    renderChatAttachments();
    sendBtn.disabled = true;

    const pendingMsg = document.createElement('div');
    pendingMsg.className = 'msg msg-ai';
    pendingMsg.textContent = attachedFiles.length
      ? `Mengunggah ${attachedFiles.length} file & memproses perintah...`
      : 'Agen sedang memproses perintah...';
    log.appendChild(pendingMsg);
    log.scrollTop = log.scrollHeight;

    const acctSel = document.getElementById('chatAccountSelect');
    const accountId = acctSel && acctSel.value ? acctSel.value : undefined;
    const payload = { model, prompt };
    if (accountId) payload.account_id = accountId;
    if (attachedFiles.length) {
      payload.attachments = attachedFiles.map((f) => ({
        name: f.name,
        mime_type: f.mime_type || undefined,
        data_base64: f.data_base64
      }));
    }
    const res = await api('/api/agent/chat', { method: 'POST', body: JSON.stringify(payload) });
    sendBtn.disabled = false;

    if (res.ok) {
      const steps = res.data.steps || [];
      const tel = res.data.model_telemetry;
      const respAtts = res.data.attachments || [];
      const rawReply = sanitizeModelReply(res.data.reply || '');
      let metaHtml = '';
      if (tel) {
        const meta = formatTelemetryChip(tel);
        metaHtml = `<span class="msg-meta${tel.downgraded ? ' warn' : ''}" title="${escapeHtml(meta.title)}">${escapeHtml(meta.label)}</span>`;
      }
      const attResultHtml = respAtts.length
        ? `<div class="msg-attachments">${respAtts.map((a) => `<span class="msg-attach-badge${a.uploaded_to_model ? ' uploaded' : ''}" title="Disimpan di ${escapeHtml(a.local_path)} · ${a.uploaded_to_model ? 'Terkirim ke model + lokal' : 'Tersedia di lokal workspace'}">${escapeHtml(a.name)} · ${a.uploaded_to_model ? 'Model + Lokal' : 'Lokal'}</span>`).join('')}</div>`
        : '';
      const traceHtml = steps.length
        ? `<details class="msg-trace"><summary>Jejak Tool (${steps.length} langkah)</summary><pre>${escapeHtml(JSON.stringify(steps, null, 2))}</pre></details>`
        : '';
      pendingMsg.innerHTML = `<div class="msg-head"><div class="msg-head-left"><strong>Omni</strong>${metaHtml}</div><button type="button" class="btn msg-copy-btn">Salin</button></div>${attResultHtml}<div class="msg-md">${renderChatMarkdown(rawReply)}</div>${traceHtml}`;
      const copyBtn = pendingMsg.querySelector('.msg-copy-btn');
      if (copyBtn) copyBtn.addEventListener('click', () => copyText(rawReply, 'Jawaban'));
    } else {
      pendingMsg.className = 'msg msg-err';
      pendingMsg.innerHTML = `<strong>Gagal:</strong> ${escapeHtml((res.data && res.data.error) || 'Terjadi kesalahan saat memanggil agen.')}`;
    }
    log.scrollTop = log.scrollHeight;
  });

  function sanitizeModelReply(raw) {
    let txt = String(raw || '').replace(/\r\n/g, '\n');
    txt = txt.replace(/<ElicitationsGroup\b[^>]*>[\s\S]*?<\/ElicitationsGroup>\s*/gi, '');
    txt = txt.replace(/<\/?Elicitations?(?:Group)?\b[^>]*\/?>/gi, '');
    txt = txt.replace(/<Step\b[^>]*\btitle="([^"]+)"[^>]*>/gi, '\n#### $1\n');
    txt = txt.replace(/<\/?(?:Steps|Step)\b[^>]*>/gi, '');
    txt = txt.replace(/\s*\[cite:\s*[\d.,\s]+\]/gi, '');
    txt = txt.replace(/https?:\/\/googleusercontent\.com\/(?:card|image_generation|youtube|map)_content\/\d+\n?/gi, '');
    txt = txt.replace(/\n{3,}/g, '\n\n');
    return txt.trim();
  }

  function formatTelemetryChip(tel) {
    const catMap = {
      MODE_CATEGORY_PRO: 'Pro',
      MODE_CATEGORY_FAST: 'Fast',
      MODE_CATEGORY_FLASH_LITE: 'Auto',
      MODE_CATEGORY_THINKING: 'Thinking',
      MODE_CATEGORY_ULTRA: 'Ultra'
    };
    const thinkMap = {
      THINKING_LEVEL_LOW: 'Low',
      THINKING_LEVEL_MEDIUM: 'Medium',
      THINKING_LEVEL_STANDARD: 'Standard',
      THINKING_LEVEL_HIGH: 'High'
    };
    const rawCat = String(tel.resolved_mode_category || '').trim();
    const rawThink = String(tel.resolved_thinking_level || '').trim();
    const cat = catMap[rawCat] || rawCat.replace(/^MODE_CATEGORY_/i, '').replace(/_/g, ' ') || 'Auto';
    const think = thinkMap[rawThink] || rawThink.replace(/^THINKING_LEVEL_/i, '').replace(/_/g, ' ');
    const parts = [cat];
    if (think && think.toLowerCase() !== 'unknown' && think.toLowerCase() !== 'unspecified') parts.push(think);
    const label = parts.join(' · ') + (tel.downgraded ? ' (downgraded)' : '');
    const title = [rawCat, rawThink, tel.transport, tel.fallback_note].filter(Boolean).join(' | ');
    return { label, title };
  }

  function renderInlineMd(str) {
    const codeTokens = [];
    let s = escapeHtml(str).replace(/`([^`]+)`/g, (_, code) => {
      const idx = codeTokens.length;
      codeTokens.push(`<code>${code}</code>`);
      return `\u0000CODE${idx}\u0000`;
    });
    s = s.replace(/\[([^\]]+)\]\((https?:\/\/[^\s)]+)\)/g, '<a href="$2" target="_blank" rel="noopener noreferrer">$1</a>');
    s = s.replace(/\*\*([^*\n]+)\*\*/g, '<strong>$1</strong>');
    s = s.replace(/(^|[^\*])\*([^*\n]+)\*(?!\*)/g, '$1<em>$2</em>');
    s = s.replace(/\u0000CODE(\d+)\u0000/g, (_, i) => codeTokens[Number(i)] || '');
    return s;
  }

  function renderChatMarkdown(text) {
    if (!text) return '<p class="muted">(Kosong)</p>';
    const codeBlocks = [];
    const withPlaceholders = text.replace(/```([a-zA-Z0-9_+-]*)\n([\s\S]*?)```/g, (_, _lang, code) => {
      const idx = codeBlocks.length;
      codeBlocks.push(`<pre class="chat-code"><code>${escapeHtml(code.replace(/\n$/, ''))}</code></pre>`);
      return `\n\u0000BLOCK${idx}\u0000\n`;
    });

    const lines = withPlaceholders.split('\n');
    const out = [];
    let i = 0;
    const isTableSep = (ln) => /^\s*\|?\s*:?-{3,}:?\s*(\|\s*:?-{3,}:?\s*)+\|?\s*$/.test(ln);
    const splitRow = (ln) => ln.trim().replace(/^\|/, '').replace(/\|$/, '').split('|').map((c) => c.trim());

    while (i < lines.length) {
      const line = lines[i];
      const trimmed = line.trim();
      if (!trimmed) { i += 1; continue; }

      const blockM = trimmed.match(/^\u0000BLOCK(\d+)\u0000$/);
      if (blockM) {
        out.push(codeBlocks[Number(blockM[1])] || '');
        i += 1;
        continue;
      }

      if (/^---+$|^\*\*\*+$/.test(trimmed)) {
        out.push('<hr>');
        i += 1;
        continue;
      }

      const headM = trimmed.match(/^(#{1,4})\s+(.+)$/);
      if (headM) {
        const tag = headM[1].length <= 3 ? 'h4' : 'h5';
        out.push(`<${tag}>${renderInlineMd(headM[2])}</${tag}>`);
        i += 1;
        continue;
      }

      if (line.includes('|') && i + 1 < lines.length && isTableSep(lines[i + 1])) {
        const headers = splitRow(line);
        i += 2;
        const rows = [];
        while (i < lines.length && lines[i].trim() && lines[i].includes('|')) {
          rows.push(splitRow(lines[i]));
          i += 1;
        }
        const thHtml = headers.map((h) => `<th>${renderInlineMd(h)}</th>`).join('');
        const tbHtml = rows.map((r) => `<tr>${headers.map((_, ci) => `<td>${renderInlineMd(r[ci] || '')}</td>`).join('')}</tr>`).join('');
        out.push(`<div class="chat-table-wrap"><table class="chat-table"><thead><tr>${thHtml}</tr></thead><tbody>${tbHtml}</tbody></table></div>`);
        continue;
      }

      if (/^>\s?/.test(trimmed)) {
        const qLines = [];
        while (i < lines.length && /^>\s?/.test(lines[i].trim())) {
          qLines.push(renderInlineMd(lines[i].trim().replace(/^>\s?/, '')));
          i += 1;
        }
        out.push(`<blockquote>${qLines.join('<br>')}</blockquote>`);
        continue;
      }

      if (/^[-*]\s+/.test(trimmed)) {
        const items = [];
        while (i < lines.length && /^[-*]\s+/.test(lines[i].trim())) {
          items.push(`<li>${renderInlineMd(lines[i].trim().replace(/^[-*]\s+/, ''))}</li>`);
          i += 1;
        }
        out.push(`<ul>${items.join('')}</ul>`);
        continue;
      }

      if (/^\d+\.\s+/.test(trimmed)) {
        const items = [];
        while (i < lines.length && /^\d+\.\s+/.test(lines[i].trim())) {
          items.push(`<li>${renderInlineMd(lines[i].trim().replace(/^\d+\.\s+/, ''))}</li>`);
          i += 1;
        }
        out.push(`<ol>${items.join('')}</ol>`);
        continue;
      }

      const pLines = [];
      while (
        i < lines.length
        && lines[i].trim()
        && !/^\u0000BLOCK\d+\u0000$/.test(lines[i].trim())
        && !/^#{1,4}\s+/.test(lines[i].trim())
        && !/^[-*]\s+/.test(lines[i].trim())
        && !/^\d+\.\s+/.test(lines[i].trim())
        && !/^>\s?/.test(lines[i].trim())
        && !/^---+$|^\*\*\*+$/.test(lines[i].trim())
        && !(lines[i].includes('|') && i + 1 < lines.length && isTableSep(lines[i + 1]))
      ) {
        pLines.push(renderInlineMd(lines[i].trim()));
        i += 1;
      }
      if (pLines.length) out.push(`<p>${pLines.join('<br>')}</p>`);
    }
    return out.join('');
  }

  function connectSse() {
    if (window.__omniSse) return;
    const es = new EventSource('/api/events');
    window.__omniSse = es;
    let sseDisconnected = false;
    es.onopen = () => {
      if (sseDisconnected) {
        sseDisconnected = false;
        const pill = document.getElementById('statusPill');
        if (pill) {
          pill.className = 'pill pill-teal tabular';
        }
        refreshAll();
      }
    };
    es.onerror = () => {
      sseDisconnected = true;
      const pill = document.getElementById('statusPill');
      if (pill) {
        pill.className = 'pill pill-amber tabular';
        pill.textContent = lang === 'en' ? 'Reconnecting...' : 'Menyambung ulang...';
      }
    };
    es.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        if (msg.type === 'approval_required') {
          showToast(`Persetujuan dibutuhkan: ${msg.tool_name}`, 'info');
          refreshAll();
        } else if (msg.type === 'approval_decided') {
          refreshAll();
        } else if (msg.type === 'models_synced') {
          api('/api/gateway/status').then((gw) => {
            if (gw.ok) {
              liveState.gateway = gw.data;
              renderChatModels(gw.data);
            }
          });
          refreshAccountsOnly();
        } else if (msg.type === 'account_usage_updated') {
          refreshAccountsOnly();
          refreshUsageOnly();
        } else if (msg.type === 'account_cooldown') {
          showToast(`Akun ${msg.account_label || msg.account_id} terkena HTTP 429 (cooldown aktif)`, 'err');
          refreshAccountsOnly();
          refreshUsageOnly();
        } else if (msg.type === 'account_health_changed') {
          const stText = msg.status === 'auth_error' ? 'perlu login ulang (401)' : msg.status;
          showToast(`Status akun ${msg.account_label || msg.account_id}: ${stText}`, msg.status === 'active' ? 'ok' : 'err');
          refreshAccountsOnly();
          refreshUsageOnly();
        }
      } catch { /* ignore */ }
    };
  }

  function avatarColorIdx(id) {
    let h = 0;
    const s = String(id || '');
    for (let i = 0; i < s.length; i += 1) h = (h * 31 + s.charCodeAt(i)) % 6;
    return `avatar-c${Math.abs(h) % 6}`;
  }

  function statusDotClass(st) {
    if (st === 'active') return 'dot-ok';
    if (st === 'cooldown') return 'dot-warn';
    if (st === 'auth_error') return 'dot-err';
    return 'dot-off';
  }

  function statusPillClass(st) {
    if (st === 'active') return 'pill-teal';
    if (st === 'cooldown') return 'pill-amber';
    if (st === 'auth_error') return 'pill-rose';
    return '';
  }

  function formatDuration(secs) {
    const s = Math.max(0, Math.floor(Number(secs) || 0));
    const m = Math.floor(s / 60);
    const r = s % 60;
    if (m >= 60) {
      const h = Math.floor(m / 60);
      return `${h}j ${String(m % 60).padStart(2, '0')}m`;
    }
    return `${String(m).padStart(2, '0')}:${String(r).padStart(2, '0')}`;
  }

  function formatEpochShort(ts, range) {
    if (!ts) return '-';
    const d = new Date(ts * 1000);
    if (range === '7d' || range === '30d') {
      return d.toLocaleDateString('id-ID', { day: '2-digit', month: 'short' });
    }
    return d.toLocaleTimeString('id-ID', { hour: '2-digit', minute: '2-digit' });
  }

  function renderAccountSwitcher() {
    const accs = liveState.accounts || [];
    const strat = liveState.routingStrategy || 'priority_failover';
    const pinned = liveState.pinnedAccountId;
    const activeCount = accs.filter((a) => a.status === 'active').length;

    const navBadge = document.getElementById('accountsNavCount');
    if (navBadge) {
      navBadge.textContent = String(accs.length);
      navBadge.classList.toggle('hidden', accs.length === 0);
    }

    const pinnedAcc = pinned ? accs.find((a) => a.id === pinned) : null;
    const swAv = document.getElementById('acctSwitcherAvatar');
    const swLbl = document.getElementById('acctSwitcherLabel');
    const swSub = document.getElementById('acctSwitcherSub');
    const ddMode = document.getElementById('acctDropdownMode');
    const swBtn = document.getElementById('acctSwitcherBtn');
    if (swAv && swLbl && swSub) {
      if (strat === 'pinned' && pinnedAcc) {
        swAv.textContent = pinnedAcc.initials || 'AC';
        swAv.className = `avatar ${avatarColorIdx(pinnedAcc.id)}`;
        swLbl.textContent = pinnedAcc.label;
        swSub.textContent = `Pinned · ${formatTierLabel(pinnedAcc.tier)}`;
        if (swBtn) swBtn.title = `${pinnedAcc.label} (Pinned · ${formatTierLabel(pinnedAcc.tier)})`;
      } else {
        swAv.textContent = accs.length ? String(activeCount) : '0';
        swAv.className = 'avatar avatar-c0';
        swLbl.textContent = strat === 'round_robin' ? 'Round Robin' : 'Auto Pool';
        swSub.textContent = `${activeCount}/${accs.length} akun aktif`;
        if (swBtn) swBtn.title = `${swLbl.textContent} (${swSub.textContent})`;
      }
    }
    if (ddMode) ddMode.textContent = strat;

    const ddList = document.getElementById('acctDropdownList');
    if (ddList) {
      if (!accs.length) {
        ddList.innerHTML = '<div class="empty-box" style="padding:0.75rem;">Belum ada akun terdaftar.</div>';
      } else {
        const autoItem = `<button type="button" class="acct-dd-item ${strat !== 'pinned' ? 'active' : ''}" data-quick-route="priority_failover">
          <div class="row"><span class="avatar avatar-c0">AP</span><div><strong style="font-size:0.83rem;">Auto Failover Pool</strong><div class="muted" style="font-size:0.74rem;">${activeCount} akun sehat</div></div></div>
          <span class="pill">Auto</span>
        </button>`;
        const items = accs.map((a) => {
          const isPin = strat === 'pinned' && pinned === a.id;
          return `<button type="button" class="acct-dd-item ${isPin ? 'active' : ''}" data-quick-pin="${escapeHtml(a.id)}">
            <div class="row" style="min-width:0;">
              <span class="avatar ${avatarColorIdx(a.id)}">${escapeHtml(a.initials)}</span>
              <div style="min-width:0;">
                <strong style="font-size:0.83rem;display:block;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${escapeHtml(a.label)}</strong>
                <div class="muted" style="font-size:0.74rem;"><span class="status-dot ${statusDotClass(a.status)}"></span> ${escapeHtml(formatTierLabel(a.tier))} · ${escapeHtml(a.status)}</div>
              </div>
            </div>
            ${isPin ? '<span class="pill pill-accent">Pin</span>' : ''}
          </button>`;
        }).join('');
        ddList.innerHTML = autoItem + items;
      }
    }

    const chatSel = document.getElementById('chatAccountSelect');
    if (chatSel) {
      const prev = chatSel.value;
      chatSel.innerHTML = '<option value="">Auto Pool (Routing Aktif)</option>' +
        accs.filter((a) => a.enabled).map((a) =>
          `<option value="${escapeHtml(a.id)}">${escapeHtml(a.label)} (${escapeHtml(formatTierLabel(a.tier))})</option>`
        ).join('');
      if (prev && accs.some((a) => a.id === prev && a.enabled)) chatSel.value = prev;
    }
  }

  function renderBarChartInto(containerEl, buckets, range) {
    if (!containerEl) return;
    if (!buckets || !buckets.length) {
      containerEl.innerHTML = '<div class="empty-box" style="width:100%;align-self:center;">Belum ada request tercatat pada rentang waktu ini.</div>';
      return;
    }
    const visible = buckets.slice(-30);
    const maxVal = Math.max(1, ...visible.map((b) => Math.max(b.ok || 0, b.rate_limited || 0, b.errors || 0)));
    const W = Math.max(360, Math.round(containerEl.clientWidth || 720));
    const H = Math.max(150, Math.round(containerEl.clientHeight || 190));
    const padL = 34;
    const padR = 14;
    const padT = 14;
    const padB = 26;
    const plotW = W - padL - padR;
    const plotH = H - padT - padB;
    const n = visible.length;
    const xAt = (i) => (n <= 1 ? padL + plotW / 2 : padL + (i / (n - 1)) * plotW);
    const yAt = (v) => padT + plotH - (Math.max(0, v) / maxVal) * plotH;

    const yTicks = Array.from(new Set([0, Math.ceil(maxVal / 2), maxVal]));
    const gridHtml = yTicks.map((tv) => {
      const y = yAt(tv).toFixed(1);
      return `<line class="line-grid" x1="${padL}" y1="${y}" x2="${W - padR}" y2="${y}"></line>
        <text class="line-axis-lbl" x="${padL - 6}" y="${(Number(y) + 4).toFixed(1)}" text-anchor="end">${tv}</text>`;
    }).join('');

    const buildPath = (key) => visible
      .map((b, i) => `${i === 0 ? 'M' : 'L'}${xAt(i).toFixed(1)},${yAt(b[key] || 0).toFixed(1)}`)
      .join(' ');

    const okPath = buildPath('ok');
    const rlPath = buildPath('rate_limited');
    const errPath = buildPath('errors');
    const okArea = `${okPath} L${xAt(n - 1).toFixed(1)},${(padT + plotH).toFixed(1)} L${xAt(0).toFixed(1)},${(padT + plotH).toFixed(1)} Z`;

    const labelStep = Math.max(1, Math.ceil(n / 7));
    const xLabels = visible.map((b, i) => {
      if (i !== 0 && i !== n - 1 && i % labelStep !== 0) return '';
      return `<text class="line-axis-lbl" x="${xAt(i).toFixed(1)}" y="${H - 6}" text-anchor="middle">${escapeHtml(formatEpochShort(b.bucket_ts, range))}</text>`;
    }).join('');

    const dotsHtml = visible.map((b, i) => {
      const x = xAt(i).toFixed(1);
      const tip = `${formatEpochShort(b.bucket_ts, range)} | Total: ${b.total}, OK: ${b.ok}, 429: ${b.rate_limited}, Err: ${b.errors}`;
      const pts = [];
      if (b.ok > 0 || n <= 12) {
        pts.push(`<circle class="line-dot-ok" cx="${x}" cy="${yAt(b.ok || 0).toFixed(1)}" r="3.2"><title>${escapeHtml(tip)}</title></circle>`);
      }
      if (b.rate_limited > 0) {
        pts.push(`<circle class="line-dot-rl" cx="${x}" cy="${yAt(b.rate_limited).toFixed(1)}" r="3.6"><title>${escapeHtml(tip)}</title></circle>`);
      }
      if (b.errors > 0) {
        pts.push(`<circle class="line-dot-err" cx="${x}" cy="${yAt(b.errors).toFixed(1)}" r="3.6"><title>${escapeHtml(tip)}</title></circle>`);
      }
      return pts.join('');
    }).join('');

    const gradId = `okAreaGrad_${containerEl.id || 'u'}`;
    containerEl.innerHTML = `<svg class="line-chart-svg" viewBox="0 0 ${W} ${H}" preserveAspectRatio="xMidYMid meet" role="img" aria-label="Grafik garis pemakaian">
      <defs>
        <linearGradient id="${gradId}" x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stop-color="var(--teal)" stop-opacity="0.22"></stop>
          <stop offset="100%" stop-color="var(--teal)" stop-opacity="0.01"></stop>
        </linearGradient>
      </defs>
      ${gridHtml}
      <path d="${okArea}" fill="url(#${gradId})"></path>
      <path class="line-path-ok" d="${okPath}"></path>
      <path class="line-path-rl" d="${rlPath}"></path>
      <path class="line-path-err" d="${errPath}"></path>
      ${dotsHtml}
      ${xLabels}
    </svg>`;
  }

  function renderDashboardOverview() {
    const accs = liveState.accounts || [];
    const activeCount = accs.filter((a) => a.status === 'active').length;
    const heroEl = document.getElementById('dashAccountsHero');
    const pillEl = document.getElementById('dashRoutingPill');
    const tierEl = document.getElementById('dashTierSummary');
    const gridEl = document.getElementById('dashWalletGrid');
    if (heroEl) heroEl.textContent = `${activeCount} / ${accs.length} aktif`;
    if (pillEl) pillEl.textContent = liveState.routingStrategy || 'priority_failover';
    if (tierEl) {
      const counts = {};
      accs.forEach((a) => {
        const k = formatTierLabel(a.tier);
        counts[k] = (counts[k] || 0) + 1;
      });
      const txt = Object.entries(counts).map(([k, v]) => `${v} ${k}`).join(' · ');
      tierEl.textContent = txt || 'Belum ada tier';
    }
    if (gridEl) {
      if (!accs.length) {
        gridEl.innerHTML = '<div class="empty-box" style="grid-column:1/-1;padding:0.75rem;">Belum ada akun. Klik + Tambah Akun untuk mulai.</div>';
      } else {
        const quotaById = new Map();
        const uAccs = (liveState.usage && Array.isArray(liveState.usage.accounts)) ? liveState.usage.accounts : [];
        uAccs.forEach((ua) => {
          if (ua && ua.account_id && ua.realtime_quota) quotaById.set(ua.account_id, ua.realtime_quota);
        });
        gridEl.innerHTML = accs.slice(0, 6).map((a) => {
          const rq = quotaById.get(a.id);
          const has5h = rq && typeof rq.five_hourly_pct === 'number';
          const hasWk = rq && typeof rq.weekly_pct === 'number';
          const quotaText = (has5h || hasWk)
            ? [has5h ? `5j ${rq.five_hourly_pct}%` : null, hasWk ? `7h ${rq.weekly_pct}%` : null].filter(Boolean).join(' · ')
            : `${formatTierLabel(a.tier)} · ${formatInt(a.requests_24h)} req`;
          return `
          <div class="wallet-mini" data-jump-tab="usage" title="${escapeHtml(a.label)} (${escapeHtml(a.status)})">
            <div class="row-between">
              <span class="avatar ${avatarColorIdx(a.id)}">${escapeHtml(a.initials)}</span>
              <span class="status-dot ${statusDotClass(a.status)}"></span>
            </div>
            <div class="wallet-mini-name" title="${escapeHtml(a.label)}">${escapeHtml(a.label)}</div>
            <div class="muted tabular wallet-mini-sub" title="${escapeHtml(quotaText)}">${escapeHtml(quotaText)}</div>
          </div>`;
        }).join('');
      }
    }
    const dashChart = document.getElementById('dashTrafficChart');
    renderBarChartInto(dashChart, liveState.usage ? liveState.usage.buckets : [], liveState.usage ? liveState.usage.range : '24h');
  }

  function renderAccountsTab() {
    const accs = liveState.accounts || [];
    const stratSel = document.getElementById('routingStrategySelect');
    const pinSel = document.getElementById('pinnedAccountSelect');
    const pinWrap = document.getElementById('pinnedAccountWrap');
    const totalBadge = document.getElementById('accountsTotalBadge');

    if (totalBadge) totalBadge.textContent = `${accs.length} akun`;
    if (stratSel) stratSel.value = liveState.routingStrategy || 'priority_failover';
    if (pinSel) {
      pinSel.innerHTML = '<option value="">(Tidak ada akun ter-pin)</option>' +
        accs.map((a) => `<option value="${escapeHtml(a.id)}">${escapeHtml(a.label)} (${escapeHtml(formatTierLabel(a.tier))})</option>`).join('');
      pinSel.value = liveState.pinnedAccountId || '';
    }
    if (pinWrap && stratSel) {
      pinWrap.style.opacity = stratSel.value === 'pinned' ? '1' : '0.6';
    }

    const listEl = document.getElementById('accountsList');
    if (!listEl) return;
    if (!accs.length) {
      listEl.innerHTML = '<div class="empty-box">Belum ada akun di pool. Klik "+ Tambah Akun" untuk menambahkan akun Gemini Web pertama Anda.</div>';
      return;
    }
    listEl.innerHTML = accs.map((a) => {
      const isPin = liveState.routingStrategy === 'pinned' && liveState.pinnedAccountId === a.id;
      const cdHtml = a.cooldown_remaining_secs > 0
        ? `<span class="pill pill-amber tabular" data-cd-until="${escapeHtml(a.cooldown_until || 0)}">Cooldown ${formatDuration(a.cooldown_remaining_secs)}</span>`
        : '';
      const softInfo = (a.soft_limit_hourly > 0 || a.soft_limit_daily > 0)
        ? `Soft limit: ${a.soft_limit_hourly || '-'} /jam, ${a.soft_limit_daily || '-'} /hari`
        : 'Soft limit: belum diatur';
      const errHtml = a.last_error ? `<div class="err" style="margin-top:0.25rem;min-height:0;">${escapeHtml(a.last_error)}</div>` : '';
      return `<div class="item-row">
        <div class="row" style="align-items:flex-start;flex:1 1 200px;min-width:0;">
          <span class="avatar avatar-lg ${avatarColorIdx(a.id)}">${escapeHtml(a.initials)}</span>
          <div class="item-main">
            <div class="row wrap" style="gap:0.4rem;">
              <strong>${escapeHtml(a.label)}</strong>
              <span class="pill ${statusPillClass(a.status)}"><span class="status-dot ${statusDotClass(a.status)}"></span>${escapeHtml(a.status)}</span>
              <span class="pill pill-cobalt">${escapeHtml(formatTierLabel(a.tier))}</span>
              ${a.auth_user ? `<span class="pill mono">u/${escapeHtml(a.auth_user)}</span>` : ''}
              ${isPin ? '<span class="pill pill-accent">Pinned</span>' : ''}
              ${cdHtml}
            </div>
            <div class="muted tabular" style="margin-top:0.25rem;">
              Prioritas #${escapeHtml(a.priority)} · Konkurensi ${escapeHtml(a.in_flight)}/${escapeHtml(a.max_concurrency)} · ${escapeHtml(a.available_models_count)} model · ${escapeHtml(a.requests_24h)} req (24j) · ${escapeHtml(softInfo)}
            </div>
            <div class="muted mono" style="font-size:0.74rem;margin-top:0.15rem;">ID: ${escapeHtml(a.id)} · ${escapeHtml(a.cookie_fingerprint)}</div>
            ${errHtml}
          </div>
        </div>
        <div class="item-actions">
          <button type="button" class="btn btn-sm" data-acc-sync="${escapeHtml(a.id)}">Sync</button>
          <button type="button" class="btn btn-sm" data-acc-edit="${escapeHtml(a.id)}">Edit</button>
          ${a.cooldown_remaining_secs > 0 ? `<button type="button" class="btn btn-sm teal" data-acc-clear-cd="${escapeHtml(a.id)}">Clear Cooldown</button>` : ''}
          <button type="button" class="btn btn-sm" data-acc-toggle="${escapeHtml(a.id)}" data-enabled="${a.enabled ? '1' : '0'}">${a.enabled ? 'Nonaktifkan' : 'Aktifkan'}</button>
          <button type="button" class="btn btn-sm danger" data-acc-delete="${escapeHtml(a.id)}" data-label="${escapeHtml(a.label)}">Hapus</button>
        </div>
      </div>`;
    }).join('');
  }

  function renderUsageTab() {
    const usg = liveState.usage;
    const accs = liveState.accounts || [];
    const accFilterEl = document.getElementById('usageAccountFilter');
    if (accFilterEl) {
      const prev = usageFilter.account_id;
      accFilterEl.innerHTML = '<option value="">Semua Akun</option>' +
        accs.map((a) => `<option value="${escapeHtml(a.id)}">${escapeHtml(a.label)}</option>`).join('');
      accFilterEl.value = prev;
    }

    document.querySelectorAll('#usageRangePills [data-usage-range]').forEach((b) => {
      const active = b.getAttribute('data-usage-range') === usageFilter.range;
      b.classList.toggle('primary', active);
    });

    const titleEl = document.getElementById('usageChartTitle');
    if (titleEl) {
      const labelMap = { '1h': '1 Jam', '24h': '24 Jam', '7d': '7 Hari', '30d': '30 Hari' };
      titleEl.textContent = `Tren Request (${labelMap[usageFilter.range] || '24 Jam'})`;
    }

    const sumEl = document.getElementById('usageSummaryCards');
    const quotaEl = document.getElementById('usageQuotaGrid');
    const chartEl = document.getElementById('usageBarChart');
    const tbody = document.getElementById('usageEventsTableBody');
    const evCountEl = document.getElementById('usageEventsCount');
    if (!usg) return;

    if (sumEl) {
      const okRate = usg.total_requests > 0 ? Math.round((usg.total_success / usg.total_requests) * 100) : 0;
      const avgLat = formatInt(usg.avg_latency_ms);
      const okCls = usg.total_success > 0 ? ' val-ok' : '';
      const rlCls = usg.total_429 > 0 ? ' val-warn' : '';
      const errCls = usg.total_401 > 0 ? ' val-err' : '';
      sumEl.innerHTML = `
        <div class="card stat-card"><div class="muted">Total Request (${escapeHtml(usg.range)})</div><p class="stat-val" title="${escapeHtml(formatInt(usg.total_requests))}">${escapeHtml(formatInt(usg.total_requests))}</p></div>
        <div class="card stat-card"><div class="muted">Sukses (2xx)</div><p class="stat-val${okCls}" title="${escapeHtml(formatInt(usg.total_success))} (${okRate}%)">${escapeHtml(formatInt(usg.total_success))} <span class="muted" style="font-size:0.82rem;">(${okRate}%)</span></p></div>
        <div class="card stat-card"><div class="muted">Rate Limit (429)</div><p class="stat-val${rlCls}">${escapeHtml(formatInt(usg.total_429))}</p></div>
        <div class="card stat-card"><div class="muted">Auth Error (401)</div><p class="stat-val${errCls}">${escapeHtml(formatInt(usg.total_401))}</p></div>
        <div class="card stat-card"><div class="muted">Rata-rata Latensi</div><p class="stat-val" title="${escapeHtml(avgLat)} ms">${escapeHtml(avgLat)} ms</p></div>`;
    }

    if (quotaEl) {
      const qAccounts = usg.accounts || [];
      if (!qAccounts.length) {
        quotaEl.innerHTML = '<div class="empty-box" style="grid-column:1/-1;">Belum ada akun terdaftar. Tambahkan akun di tab Akun &amp; Routing.</div>';
      } else {
        quotaEl.innerHTML = qAccounts.map((a) => {
          const rq = a.realtime_quota && typeof a.realtime_quota === 'object' ? a.realtime_quota : null;
          const hasRtFiveHr = rq && typeof rq.five_hourly_pct === 'number';
          const hasRtWeekly = rq && typeof rq.weekly_pct === 'number';
          const hasRt = hasRtFiveHr || hasRtWeekly;

          const hasDaily = a.soft_limit_daily > 0;
          const hasHourly = a.soft_limit_hourly > 0;
          const dailyPctNum = hasDaily ? Math.min(999, Math.round((Number(a.requests_24h || 0) / a.soft_limit_daily) * 1000) / 10) : null;
          const hourlyPctNum = hasHourly ? Math.min(999, Math.round((Number(a.requests_1h || 0) / a.soft_limit_hourly) * 1000) / 10) : null;

          const pctTone = (val) => (a.status === 'cooldown' || a.status === 'auth_error' || val >= 90
            ? 'fill-err'
            : (val >= 70 ? 'fill-warn' : 'fill-ok'));

          const fmtResetTime = (iso, withDate) => {
            if (!iso) return '';
            const d = new Date(iso);
            if (Number.isNaN(d.getTime())) return '';
            return withDate
              ? d.toLocaleString('id-ID', { day: '2-digit', month: 'short', hour: '2-digit', minute: '2-digit' })
              : d.toLocaleTimeString('id-ID', { hour: '2-digit', minute: '2-digit' });
          };

          const renderMeter = (label, pctVal, leftSub, rightSub) => {
            const p = Math.max(0, Number.isFinite(pctVal) ? pctVal : 0);
            const bar = Math.min(100, p);
            const cls = pctTone(p);
            return `<div class="quota-meter">
              <div class="quota-meter-head">
                <span class="muted">${escapeHtml(label)}</span>
                <span class="quota-pct-val">${escapeHtml(`${p.toFixed(p % 1 === 0 ? 0 : 1)}%`)}</span>
              </div>
              <div class="progress-track slim" role="progressbar" aria-valuenow="${Math.round(bar)}" aria-valuemin="0" aria-valuemax="100">
                <div class="progress-fill ${cls}" style="width:${bar.toFixed(1)}%"></div>
              </div>
              ${(leftSub || rightSub) ? `<div class="quota-meter-sub"><span>${escapeHtml(leftSub)}</span><span>${escapeHtml(rightSub)}</span></div>` : ''}
            </div>`;
          };

          let metersHtml = '';
          if (hasRt) {
            if (hasRtFiveHr) {
              const rst5h = fmtResetTime(rq.five_hourly_resets_at, false);
              const rem5h = rq.five_hourly_remaining ? `Sisa ${formatInt(rq.five_hourly_remaining)}` : '';
              metersHtml += renderMeter('Limit 5 Jam', rq.five_hourly_pct, rst5h ? `Reset ${rst5h}` : '', rem5h);
            }
            if (hasRtWeekly) {
              const rstWk = fmtResetTime(rq.weekly_resets_at, true);
              const remWk = rq.weekly_remaining ? `Sisa ${formatInt(rq.weekly_remaining)}` : '';
              metersHtml += renderMeter('Limit Mingguan', rq.weekly_pct, rstWk ? `Reset ${rstWk}` : '', remWk);
            }
          } else if (hasDaily || hasHourly) {
            const rawPct = hasDaily && hasHourly
              ? Math.max(dailyPctNum, hourlyPctNum)
              : (hasDaily ? dailyPctNum : hourlyPctNum);
            const parts = [];
            if (hasHourly) parts.push(`1j: ${formatInt(a.requests_1h)}/${formatInt(a.soft_limit_hourly)}`);
            if (hasDaily) parts.push(`24j: ${formatInt(a.requests_24h)}/${formatInt(a.soft_limit_daily)}`);
            metersHtml = renderMeter('Soft Limit', rawPct, parts.join(' · '), '');
          } else {
            const note = a.status === 'auth_error' ? 'Perlu sync cookie' : 'Belum tersinkron';
            metersHtml = `<div class="quota-meter">
              <div class="quota-meter-head">
                <span class="muted">Limit 5 Jam &amp; Mingguan</span>
                <span class="muted">${escapeHtml(note)}</span>
              </div>
              <div class="progress-track slim"><div class="progress-fill ${a.status === 'auth_error' ? 'fill-err' : 'fill-ok'}" style="width:0%"></div></div>
            </div>`;
          }

          const cdBadge = a.cooldown_remaining_secs > 0
            ? `<span class="pill pill-amber tabular" data-cd-until="${escapeHtml(a.cooldown_until || 0)}">Cooldown ${formatDuration(a.cooldown_remaining_secs)}</span>`
            : `<span class="pill ${statusPillClass(a.status)}">${escapeHtml(a.status)}</span>`;

          const subMeta = a.auto_switch_soft
            ? `${formatTierLabel(a.tier)} · Auto-Switch`
            : formatTierLabel(a.tier);

          const footStats = `24j: ${formatInt(a.requests_24h)} req · 429: ${formatInt(a.rate_limited_range)} · ${formatInt(a.avg_latency_ms)} ms`;

          return `<div class="card quota-card interactive">
            <div class="row-between wrap">
              <div class="row" style="flex:1 1 150px;min-width:0;">
                <span class="avatar ${avatarColorIdx(a.account_id)}">${escapeHtml(a.initials)}</span>
                <div style="min-width:0;flex:1;">
                  <strong style="display:block;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;" title="${escapeHtml(a.label)}">${escapeHtml(a.label)}</strong>
                  <span class="muted" style="font-size:0.75rem;display:block;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${escapeHtml(subMeta)}</span>
                </div>
              </div>
              ${cdBadge}
            </div>
            <div class="quota-meters">${metersHtml}</div>
            <div class="quota-footer">
              <span class="muted tabular">${escapeHtml(footStats)}</span>
              <div class="row wrap" style="gap:0.4rem;">
                <button type="button" class="btn btn-sm" data-acc-edit="${escapeHtml(a.account_id)}">Soft Limit</button>
                ${a.cooldown_remaining_secs > 0 ? `<button type="button" class="btn btn-sm teal" data-acc-clear-cd="${escapeHtml(a.account_id)}">Clear</button>` : ''}
              </div>
            </div>
          </div>`;
        }).join('');
      }
    }

    renderBarChartInto(chartEl, usg.buckets || [], usg.range || usageFilter.range);

    const events = usg.recent_events || [];
    if (evCountEl) evCountEl.textContent = `${events.length} event`;
    if (tbody) {
      if (!events.length) {
        tbody.innerHTML = '<tr><td colspan="7" class="muted" style="text-align:center;padding:1.2rem;">Belum ada event pemakaian tercatat pada filter ini.</td></tr>';
      } else {
        tbody.innerHTML = events.map((e) => {
          const stCls = e.status_code >= 200 && e.status_code < 300
            ? 'pill-teal'
            : (e.status_code === 429 ? 'pill-amber' : 'pill-rose');
          const timeStr = new Date(e.ts * 1000).toLocaleString('id-ID', { day: '2-digit', month: 'short', hour: '2-digit', minute: '2-digit', second: '2-digit' });
          const noteStr = e.error_kind || '-';
          return `<tr>
            <td class="mono tabular td-nowrap">${escapeHtml(timeStr)}</td>
            <td class="td-trunc" title="${escapeHtml(e.account_label)}"><strong>${escapeHtml(e.account_label)}</strong></td>
            <td class="mono td-trunc" title="${escapeHtml(e.model_id)}">${escapeHtml(e.model_id)}</td>
            <td class="td-nowrap"><span class="pill ${stCls} tabular">${escapeHtml(e.status_code)}</span></td>
            <td class="tabular td-nowrap">${escapeHtml(formatInt(e.latency_ms))} ms</td>
            <td class="mono tabular td-nowrap">${escapeHtml(formatInt(e.chars_in))} / ${escapeHtml(formatInt(e.chars_out))}</td>
            <td class="muted td-note" title="${escapeHtml(noteStr)}">${escapeHtml(noteStr)}</td>
          </tr>`;
        }).join('');
      }
    }
  }

  async function refreshAccountsOnly() {
    const accs = await api('/api/accounts');
    if (accs.ok) {
      liveState.accounts = accs.data.accounts || [];
      liveState.routingStrategy = accs.data.routing_strategy || 'priority_failover';
      liveState.pinnedAccountId = accs.data.pinned_account_id || null;
      renderAccountSwitcher();
      renderDashboardOverview();
      renderAccountsTab();
    }
  }

  async function refreshUsageOnly(opts = {}) {
    const uq = new URLSearchParams({ range: usageFilter.range });
    if (usageFilter.account_id) uq.set('account_id', usageFilter.account_id);
    if (usageFilter.status) uq.set('status', usageFilter.status);
    if (opts && opts.forceRefresh) uq.set('refresh', '1');
    const usg = await api(`/api/usage?${uq.toString()}`);
    if (usg.ok) {
      liveState.usage = usg.data;
      renderUsageTab();
      renderDashboardOverview();
      return true;
    }
    return false;
  }

  function startCooldownTicker() {
    if (cooldownTimer) return;
    cooldownTimer = setInterval(() => {
      const nowSec = Math.floor(Date.now() / 1000);
      let anyExpired = false;
      document.querySelectorAll('[data-cd-until]').forEach((el) => {
        const until = Number(el.getAttribute('data-cd-until') || 0);
        const rem = Math.max(0, until - nowSec);
        if (rem <= 0) {
          el.textContent = 'Siap';
          el.className = 'pill pill-teal';
          el.removeAttribute('data-cd-until');
          anyExpired = true;
        } else {
          el.textContent = `Cooldown ${formatDuration(rem)}`;
        }
      });
      if (anyExpired) refreshAccountsOnly();
    }, 1000);
  }

  function openAddAccountModal() {
    openModal(
      'Tambah Akun Gemini Web',
      `<form id="addAccountModalForm">
        <p class="muted">Tempel cookie string atau JSON hasil ekspor dari ekstensi Chrome. Nilai cookie disimpan aman di SQLite lokal dan tidak pernah ditampilkan kembali.</p>
        <label for="addAccLabel">Label Akun</label>
        <input id="addAccLabel" type="text" placeholder="Contoh: Pro Utama" maxlength="64" required>
        <div class="form-grid-3">
          <div>
            <label for="addAccAuthUser">Index auth_user (opsional)</label>
            <input id="addAccAuthUser" type="text" placeholder="0, 1, 2...">
          </div>
          <div>
            <label for="addAccPriority">Prioritas (kecil = utama)</label>
            <input id="addAccPriority" type="number" min="1" max="9999" value="${(liveState.accounts.length + 1) * 10}">
          </div>
          <div>
            <label for="addAccConc">Max Konkurensi</label>
            <input id="addAccConc" type="number" min="1" max="16" value="2">
          </div>
        </div>
        <div class="split-2" style="margin-top:0.5rem;">
          <div>
            <label for="addAccSoftH">Soft Limit / Jam (0 = nonaktif)</label>
            <input id="addAccSoftH" type="number" min="0" value="0">
          </div>
          <div>
            <label for="addAccSoftD">Soft Limit / 24 Jam (0 = nonaktif)</label>
            <input id="addAccSoftD" type="number" min="0" value="0">
          </div>
        </div>
        <label for="addAccCookie">Cookie String atau JSON</label>
        <textarea id="addAccCookie" rows="4" placeholder="SAPISID=...; __Secure-1PSID=..." required></textarea>
        <p id="addAccErr" class="err" role="alert"></p>
      </form>`,
      '<button type="button" id="addAccCancelBtn" class="btn">Batal</button><button type="button" id="addAccSubmitBtn" class="btn accent">Simpan &amp; Sinkronkan</button>'
    );
    document.getElementById('addAccCancelBtn').addEventListener('click', closeModal);
    document.getElementById('addAccSubmitBtn').addEventListener('click', async () => {
      const btn = document.getElementById('addAccSubmitBtn');
      const errEl = document.getElementById('addAccErr');
      errEl.textContent = '';
      const label = document.getElementById('addAccLabel').value.trim();
      const raw = document.getElementById('addAccCookie').value.trim();
      if (!label || !raw) {
        errEl.textContent = 'Label akun dan cookie wajib diisi.';
        return;
      }
      btn.disabled = true;
      btn.textContent = 'Menyimpan...';
      const res = await api('/api/accounts', {
        method: 'POST',
        body: JSON.stringify({
          label,
          raw,
          auth_user: document.getElementById('addAccAuthUser').value.trim() || undefined,
          priority: Number(document.getElementById('addAccPriority').value) || 10,
          max_concurrency: Number(document.getElementById('addAccConc').value) || 2,
          soft_limit_hourly: Number(document.getElementById('addAccSoftH').value) || 0,
          soft_limit_daily: Number(document.getElementById('addAccSoftD').value) || 0,
          auto_switch_soft: true
        })
      });
      btn.disabled = false;
      btn.textContent = 'Simpan & Sinkronkan';
      if (res.ok) {
        closeModal();
        showToast(`Akun "${label}" ditambahkan dan disinkronkan`, 'ok');
        refreshAll();
      } else {
        errEl.textContent = (res.data && res.data.error) || 'Gagal menambahkan akun.';
      }
    });
  }

  function openEditAccountModal(accountId) {
    const acc = (liveState.accounts || []).find((a) => a.id === accountId);
    if (!acc) return;
    openModal(
      `Edit Akun: ${acc.label}`,
      `<form id="editAccountModalForm">
        <label for="editAccLabel">Label Akun</label>
        <input id="editAccLabel" type="text" value="${escapeHtml(acc.label)}" maxlength="64" required>
        <div class="form-grid-3">
          <div>
            <label for="editAccAuthUser">Index auth_user</label>
            <input id="editAccAuthUser" type="text" value="${escapeHtml(acc.auth_user || '')}">
          </div>
          <div>
            <label for="editAccPriority">Prioritas</label>
            <input id="editAccPriority" type="number" min="1" max="9999" value="${escapeHtml(acc.priority)}">
          </div>
          <div>
            <label for="editAccConc">Max Konkurensi</label>
            <input id="editAccConc" type="number" min="1" max="16" value="${escapeHtml(acc.max_concurrency)}">
          </div>
        </div>
        <div class="split-2" style="margin-top:0.5rem;">
          <div>
            <label for="editAccSoftH">Soft Limit / Jam (0 = nonaktif)</label>
            <input id="editAccSoftH" type="number" min="0" value="${escapeHtml(acc.soft_limit_hourly)}">
          </div>
          <div>
            <label for="editAccSoftD">Soft Limit / 24 Jam (0 = nonaktif)</label>
            <input id="editAccSoftD" type="number" min="0" value="${escapeHtml(acc.soft_limit_daily)}">
          </div>
        </div>
        <label style="display:flex;align-items:center;gap:0.5rem;margin-top:0.8rem;cursor:pointer;">
          <input id="editAccAutoSwitch" type="checkbox" style="width:auto;min-height:auto;" ${acc.auto_switch_soft ? 'checked' : ''}>
          <span>Otomatis alihkan ke akun lain saat mencapai 90% soft limit</span>
        </label>
        <p id="editAccErr" class="err" role="alert"></p>
      </form>`,
      '<button type="button" id="editAccCancelBtn" class="btn">Batal</button><button type="button" id="editAccSaveBtn" class="btn primary">Simpan Perubahan</button>'
    );
    document.getElementById('editAccCancelBtn').addEventListener('click', closeModal);
    document.getElementById('editAccSaveBtn').addEventListener('click', async () => {
      const btn = document.getElementById('editAccSaveBtn');
      btn.disabled = true;
      const res = await api(`/api/accounts/${encodeURIComponent(accountId)}`, {
        method: 'PATCH',
        body: JSON.stringify({
          label: document.getElementById('editAccLabel').value.trim(),
          auth_user: document.getElementById('editAccAuthUser').value.trim(),
          priority: Number(document.getElementById('editAccPriority').value) || acc.priority,
          max_concurrency: Number(document.getElementById('editAccConc').value) || acc.max_concurrency,
          soft_limit_hourly: Number(document.getElementById('editAccSoftH').value) || 0,
          soft_limit_daily: Number(document.getElementById('editAccSoftD').value) || 0,
          auto_switch_soft: document.getElementById('editAccAutoSwitch').checked
        })
      });
      btn.disabled = false;
      if (res.ok) {
        closeModal();
        showToast('Pengaturan akun diperbarui', 'ok');
        refreshAll();
      } else {
        document.getElementById('editAccErr').textContent = (res.data && res.data.error) || 'Gagal menyimpan perubahan.';
      }
    });
  }

  async function runVerifyAllAccounts(btnEl) {
    if (btnEl) btnEl.disabled = true;
    showToast('Memverifikasi kesehatan semua sesi akun...', 'info');
    const res = await api('/api/accounts/verify-all', { method: 'POST' });
    if (btnEl) btnEl.disabled = false;
    if (res.ok) {
      showToast(`Verifikasi selesai (${res.data.checked || 0} akun diperiksa)`, 'ok');
      refreshAll();
    } else {
      showToast((res.data && res.data.error) || 'Gagal memverifikasi akun', 'err');
    }
  }

  async function saveRouting(strategy, pinnedAccountId) {
    const res = await api('/api/gateway/routing', {
      method: 'PUT',
      body: JSON.stringify({
        routing_strategy: strategy,
        pinned_account_id: pinnedAccountId || null
      })
    });
    if (res.ok) {
      showToast(`Strategi routing disimpan: ${strategy}`, 'ok');
      refreshAll();
    } else {
      showToast((res.data && res.data.error) || 'Gagal menyimpan routing', 'err');
    }
  }

  for (const id of ['dashAddAccountBtn', 'openAddAccountBtn', 'ddAddAccountBtn']) {
    const el = document.getElementById(id);
    if (el) el.addEventListener('click', () => { closeAccountDropdown(); openAddAccountModal(); });
  }
  for (const id of ['dashVerifyAllBtn', 'verifyAllAccountsBtn']) {
    const el = document.getElementById(id);
    if (el) el.addEventListener('click', () => runVerifyAllAccounts(el));
  }
  const nativeLoginBtn = document.getElementById('nativeLoginBtn');
  if (nativeLoginBtn) {
    nativeLoginBtn.addEventListener('click', async () => {
      nativeLoginBtn.disabled = true;
      const hasExisting = document.querySelectorAll('#accountsList .account-card, #usageAccountCards .quota-card').length > 0;
      showToast('Membuka jendela browser native (tanpa ekstensi). Login ke Google lalu tutup jendela browser...', 'info');
      const res = await api('/api/native-engine/login', {
        method: 'POST',
        body: JSON.stringify(hasExisting ? { new_account: true } : {})
      });
      nativeLoginBtn.disabled = false;
      if (res.ok && res.data && res.data.ok) {
        showToast(`Login Native berhasil (${res.data.tier || 'active'}, ${res.data.models_count || 0} model). Tanpa ekstensi!`, 'ok');
        refreshAll();
      } else {
        showToast((res.data && res.data.error) || 'Login Native gagal atau dibatalkan', 'err');
      }
    });
  }

  const saveRoutingBtn = document.getElementById('saveRoutingBtn');
  if (saveRoutingBtn) {
    saveRoutingBtn.addEventListener('click', () => {
      const strat = document.getElementById('routingStrategySelect').value;
      const pin = document.getElementById('pinnedAccountSelect').value;
      saveRouting(strat, strat === 'pinned' ? pin : null);
    });
  }
  const stratSelEl = document.getElementById('routingStrategySelect');
  if (stratSelEl) {
    stratSelEl.addEventListener('change', () => {
      const wrap = document.getElementById('pinnedAccountWrap');
      if (wrap) wrap.style.opacity = stratSelEl.value === 'pinned' ? '1' : '0.6';
    });
  }

  document.querySelectorAll('#usageRangePills [data-usage-range]').forEach((btn) => {
    btn.addEventListener('click', () => {
      usageFilter.range = btn.getAttribute('data-usage-range') || '24h';
      refreshUsageOnly();
    });
  });
  const usageAccFilter = document.getElementById('usageAccountFilter');
  if (usageAccFilter) {
    usageAccFilter.addEventListener('change', () => {
      usageFilter.account_id = usageAccFilter.value;
      refreshUsageOnly();
    });
  }
  const usageStFilter = document.getElementById('usageStatusFilter');
  if (usageStFilter) {
    usageStFilter.addEventListener('change', () => {
      usageFilter.status = usageStFilter.value;
      refreshUsageOnly();
    });
  }
  const refreshUsageBtn = document.getElementById('refreshUsageBtn');
  if (refreshUsageBtn) {
    refreshUsageBtn.addEventListener('click', async () => {
      refreshUsageBtn.disabled = true;
      refreshUsageBtn.classList.add('is-spinning');
      try {
        await refreshUsageOnly();
        showToast('Data usage diperbarui', 'ok');
      } finally {
        refreshUsageBtn.disabled = false;
        refreshUsageBtn.classList.remove('is-spinning');
      }
    });
  }
  const refreshRealtimeQuotaBtn = document.getElementById('refreshRealtimeQuotaBtn');
  if (refreshRealtimeQuotaBtn) {
    refreshRealtimeQuotaBtn.addEventListener('click', async () => {
      const lblEl = refreshRealtimeQuotaBtn.querySelector('.btn-label');
      const origText = lblEl ? lblEl.textContent : refreshRealtimeQuotaBtn.textContent;
      refreshRealtimeQuotaBtn.disabled = true;
      if (lblEl) lblEl.textContent = 'Menyegarkan...';
      else refreshRealtimeQuotaBtn.textContent = 'Menyegarkan...';
      try {
        const ok = await refreshUsageOnly({ forceRefresh: true });
        showToast(ok ? 'Kuota realtime Gemini Web diperbarui' : 'Gagal menyegarkan kuota realtime', ok ? 'ok' : 'err');
      } finally {
        refreshRealtimeQuotaBtn.disabled = false;
        if (lblEl) lblEl.textContent = origText;
        else refreshRealtimeQuotaBtn.textContent = origText;
      }
    });
  }
  function triggerUsageExport(fmt) {
    const q = new URLSearchParams({ range: usageFilter.range, format: fmt });
    if (usageFilter.account_id) q.set('account_id', usageFilter.account_id);
    if (usageFilter.status) q.set('status', usageFilter.status);
    window.location.href = `/api/usage/export?${q.toString()}`;
  }
  const expJsonBtn = document.getElementById('exportUsageJsonBtn');
  if (expJsonBtn) expJsonBtn.addEventListener('click', () => triggerUsageExport('json'));
  const expCsvBtn = document.getElementById('exportUsageCsvBtn');
  if (expCsvBtn) expCsvBtn.addEventListener('click', () => triggerUsageExport('csv'));

  document.addEventListener('click', async (ev) => {
    const qRoute = ev.target.closest('[data-quick-route]');
    if (qRoute) {
      closeAccountDropdown();
      await saveRouting(qRoute.getAttribute('data-quick-route'), null);
      return;
    }
    const qPin = ev.target.closest('[data-quick-pin]');
    if (qPin) {
      closeAccountDropdown();
      await saveRouting('pinned', qPin.getAttribute('data-quick-pin'));
      return;
    }
    const syncBtn = ev.target.closest('[data-acc-sync]');
    if (syncBtn) {
      const id = syncBtn.getAttribute('data-acc-sync');
      syncBtn.disabled = true;
      const res = await api(`/api/accounts/${encodeURIComponent(id)}/sync`, { method: 'POST' });
      syncBtn.disabled = false;
      showToast(res.ok ? `Sync selesai (Tier: ${res.data.tier}, ${res.data.available_models_count} model)` : ((res.data && res.data.error) || 'Sync gagal'), res.ok ? 'ok' : 'err');
      refreshAll();
      return;
    }
    const editBtn = ev.target.closest('[data-acc-edit]');
    if (editBtn) {
      openEditAccountModal(editBtn.getAttribute('data-acc-edit'));
      return;
    }
    const cdBtn = ev.target.closest('[data-acc-clear-cd]');
    if (cdBtn) {
      const id = cdBtn.getAttribute('data-acc-clear-cd');
      cdBtn.disabled = true;
      const res = await api(`/api/accounts/${encodeURIComponent(id)}/clear-cooldown`, { method: 'POST' });
      cdBtn.disabled = false;
      showToast(res.ok ? 'Cooldown akun dibersihkan' : 'Gagal membersihkan cooldown', res.ok ? 'ok' : 'err');
      refreshAll();
      return;
    }
    const togBtn = ev.target.closest('[data-acc-toggle]');
    if (togBtn) {
      const id = togBtn.getAttribute('data-acc-toggle');
      const curEn = togBtn.getAttribute('data-enabled') === '1';
      togBtn.disabled = true;
      const res = await api(`/api/accounts/${encodeURIComponent(id)}`, {
        method: 'PATCH',
        body: JSON.stringify({ enabled: !curEn })
      });
      togBtn.disabled = false;
      showToast(res.ok ? (!curEn ? 'Akun diaktifkan' : 'Akun dinonaktifkan') : 'Gagal mengubah status akun', res.ok ? 'ok' : 'err');
      refreshAll();
      return;
    }
    const delBtn = ev.target.closest('[data-acc-delete]');
    if (delBtn) {
      const id = delBtn.getAttribute('data-acc-delete');
      const lbl = delBtn.getAttribute('data-label') || id;
      openModal(
        'Hapus Akun dari Pool',
        `<p>Hapus akun <strong>${escapeHtml(lbl)}</strong> dari pool lokal? Riwayat log usage tetap tersimpan di SQLite.</p>`,
        '<button type="button" id="delAccCancel" class="btn">Batal</button><button type="button" id="delAccGo" class="btn danger">Ya, Hapus Akun</button>'
      );
      document.getElementById('delAccCancel').addEventListener('click', closeModal);
      document.getElementById('delAccGo').addEventListener('click', async () => {
        const res = await api(`/api/accounts/${encodeURIComponent(id)}`, { method: 'DELETE' });
        closeModal();
        showToast(res.ok ? `Akun "${lbl}" dihapus` : 'Gagal menghapus akun', res.ok ? 'ok' : 'err');
        refreshAll();
      });
    }
  });

  // Wave 3: Connect Snippets, MCP TTL Token, Security Hardening & Fail2Ban
  function renderConnectSnippets() {
    const body = document.getElementById('connectSnippetBody');
    const ctxBar = document.getElementById('connectCtxMeta');
    const warnEl = document.getElementById('connectSecretWarn');
    if (!body || !ctxBar) return;

    if (warnEl) {
      if (connectState.showSecrets) {
        warnEl.textContent = lang === 'en'
          ? 'Secrets are visible on screen. Do not share screenshots while this option is enabled.'
          : 'Secret sedang ditampilkan di layar. Jangan bagikan tangkapan layar saat opsi ini aktif.';
        warnEl.classList.remove('hidden');
      } else {
        warnEl.textContent = '';
        warnEl.classList.add('hidden');
      }
    }

    document.querySelectorAll('#connectTargetTabs [data-connect-target]').forEach((btn) => {
      const isAct = btn.getAttribute('data-connect-target') === connectState.target;
      btn.classList.toggle('active', isAct);
      btn.setAttribute('aria-selected', String(isAct));
      btn.setAttribute('tabindex', isAct ? '0' : '-1');
    });

    if (connectState.loading) {
      ctxBar.innerHTML = '';
      body.innerHTML = `<div class="empty-box">${escapeHtml(t('conn_loading'))}</div>`;
      return;
    }

    if (connectState.error) {
      ctxBar.innerHTML = '';
      body.innerHTML = `
        <div class="empty-box">
          <div class="err" role="alert">${escapeHtml(connectState.error)}</div>
          <button type="button" class="btn btn-sm" id="connectRetryBtn" style="margin-top:0.65rem;">${lang === 'en' ? 'Retry' : 'Muat Ulang'}</button>
        </div>`;
      const retryBtn = document.getElementById('connectRetryBtn');
      if (retryBtn) retryBtn.addEventListener('click', () => loadConnectSnippets());
      return;
    }

    const payload = connectState.data;
    if (!payload || !Array.isArray(payload.snippets) || !payload.snippets.length) {
      ctxBar.innerHTML = '';
      body.innerHTML = `<div class="empty-box">${lang === 'en' ? 'No configuration snippets returned by daemon.' : 'Belum ada snippet konfigurasi dari daemon.'}</div>`;
      return;
    }

    const ctx = payload.context || {};
    ctxBar.innerHTML = `
      <span class="pill pill-cobalt" title="Gateway OpenAI URL">Gateway: ${escapeHtml(ctx.gateway_v1_url || '-')}</span>
      <span class="pill pill-teal" title="MCP Endpoint URL">MCP: ${escapeHtml(ctx.mcp_url || '-')}</span>
      <span class="pill" title="Default Model">Model: ${escapeHtml(ctx.default_model || '-')}</span>
      <span class="pill ${ctx.secrets_redacted ? '' : 'pill-amber'}">${ctx.secrets_redacted ? (lang === 'en' ? 'Secrets: Redacted' : 'Secret: Disembunyikan') : (lang === 'en' ? 'Secrets: Visible' : 'Secret: Terlihat')}</span>`;

    if (connectState.target === 'gemini') {
      const gwRoot = String(ctx.gateway_v1_url || 'http://127.0.0.1:8081/v1').replace(/\/v1\/?$/, '');
      const savedCustomModel = (() => {
        try { return localStorage.getItem('omni_gemini_custom_model') || ''; } catch { return ''; }
      })();
      const activeModel = (savedCustomModel || ctx.default_model || 'gemini-auto').trim();
      const cleanModel = activeModel.replace(/^models\//, '');
      const apiKeyPlaceholder = ctx.secrets_redacted ? '***REDACTED***' : (ctx.api_key || 'YOUR_GEMINI_OMNI_API_KEY');
      const genUrl = `${gwRoot}/v1beta/models/${cleanModel}:generateContent`;
      const streamUrl = `${gwRoot}/v1beta/models/${cleanModel}:streamGenerateContent?alt=sse`;
      const curlSnippet = `curl -X POST "${streamUrl}" \\
  -H "x-goog-api-key: ${apiKeyPlaceholder}" \\
  -H "Content-Type: application/json" \\
  -d '{"contents":[{"role":"user","parts":[{"text":"Halo"}]}]}'`;
      const pySnippet = `from google import genai
from google.genai import types

client = genai.Client(
    api_key="${apiKeyPlaceholder}",
    http_options=types.HttpOptions(base_url="${gwRoot}"),
)
resp = client.models.generate_content(
    model="${cleanModel}",
    contents="Halo",
)
print(resp.text)`;

      body.innerHTML = `
        <div class="connect-meta-row">
          <div>
            <strong>Google Gemini API Format (/v1beta/models)</strong>
            <span class="muted mono" style="margin-left:0.45rem;font-size:0.8rem;">${escapeHtml(gwRoot)}/v1beta</span>
          </div>
          <div class="row wrap">
            <span class="pill pill-teal">Streaming SSE</span>
            <span class="pill pill-cobalt">Auto 1-Sesi</span>
          </div>
        </div>

        <div style="margin-top:0.75rem;margin-bottom:0.85rem;">
          <label for="geminiCustomModelInput" style="display:block;font-size:0.84rem;font-weight:600;margin-bottom:0.35rem;">
            ${lang === 'en' ? 'Custom Model (Gemini API format)' : 'Custom Model (format Gemini API)'}
          </label>
          <div class="row wrap" style="gap:0.5rem;">
            <input id="geminiCustomModelInput" type="text" class="mono" value="${escapeHtml(activeModel)}"
              placeholder="gemini-auto | gemini-helium | gemini-4-neon@think=high | models/gemini-2.5-pro"
              style="flex:1;min-width:260px;padding:0.48rem 0.68rem;border:1px solid var(--border);border-radius:8px;background:var(--surface-2, var(--surface));color:var(--text);" />
            <button id="saveGeminiCustomModelBtn" type="button" class="btn btn-sm">${lang === 'en' ? 'Apply' : 'Terapkan'}</button>
          </div>
          <div class="muted" style="font-size:0.78rem;margin-top:0.3rem;">
            Endpoint: <code class="mono">${escapeHtml(genUrl)}</code>
          </div>
        </div>

        <div class="code-copy-box">
          <pre id="geminiCurlPre" class="mono">${escapeHtml(curlSnippet)}</pre>
          <button id="copyGeminiCurlBtn" type="button" class="btn btn-sm">${escapeHtml(t('btn_copy'))}</button>
        </div>

        <div style="margin-top:0.85rem;">
          <strong style="font-size:0.84rem;">Python SDK (<code>google-genai</code>)</strong>
          <div class="code-copy-box">
            <pre id="geminiPyPre" class="mono">${escapeHtml(pySnippet)}</pre>
            <button id="copyGeminiPyBtn" type="button" class="btn btn-sm">${escapeHtml(t('btn_copy'))}</button>
          </div>
        </div>

        <ul class="connect-notes">
          <li>Mendukung header <code>x-goog-api-key</code>, <code>Authorization: Bearer</code>, atau query <code>?key=...</code>.</li>
          <li>Prefix <code>models/</code> pada nama model otomatis dibersihkan di server.</li>
          <li>Multi-turn otomatis menempel di 1 sesi chat Gemini Web yang sama (atau paksa via header <code>x-omni-session-id</code>).</li>
        </ul>`;

      const modelInput = document.getElementById('geminiCustomModelInput');
      const applyBtn = document.getElementById('saveGeminiCustomModelBtn');
      const applyCustomModel = () => {
        const val = ((modelInput && modelInput.value) || '').trim() || 'gemini-auto';
        try { localStorage.setItem('omni_gemini_custom_model', val); } catch {}
        renderConnectSnippets();
      };
      if (applyBtn) applyBtn.addEventListener('click', applyCustomModel);
      if (modelInput) {
        modelInput.addEventListener('keydown', (ev) => {
          if (ev.key === 'Enter') { ev.preventDefault(); applyCustomModel(); }
        });
      }
      const copyCurlBtn = document.getElementById('copyGeminiCurlBtn');
      if (copyCurlBtn) copyCurlBtn.addEventListener('click', () => copyText(curlSnippet, 'Snippet cURL Gemini API'));
      const copyPyBtn = document.getElementById('copyGeminiPyBtn');
      if (copyPyBtn) copyPyBtn.addEventListener('click', () => copyText(pySnippet, 'Snippet Python Gemini API'));
      return;
    }

    const item = payload.snippets.find((s) => s.target === connectState.target) || payload.snippets[0];
    const envLines = Array.isArray(item.env_commands) ? item.env_commands : [];
    const notes = Array.isArray(item.notes) ? item.notes : [];
    const cliWriteCmd = `.\\target\\release\\gemini-omni.exe connect ${item.target} --write`;

    body.innerHTML = `
      <div class="connect-meta-row">
        <div>
          <strong>${escapeHtml(item.display_name || item.target)}</strong>
          <span class="muted mono" style="margin-left:0.45rem;font-size:0.8rem;">${escapeHtml(item.config_path || '')}</span>
        </div>
        <div class="row wrap">
          <span class="pill">${escapeHtml(String(item.format || 'json').toUpperCase())}</span>
          ${item.supports_write ? `<span class="pill pill-teal">${lang === 'en' ? 'Auto-Write Ready' : 'Siap --write'}</span>` : ''}
        </div>
      </div>

      <div class="code-copy-box">
        <pre id="connectSnippetPre" class="mono">${escapeHtml(item.snippet || '')}</pre>
        <button id="copyConnectSnippetBtn" type="button" class="btn btn-sm">${escapeHtml(t('btn_copy'))}</button>
      </div>

      ${envLines.length ? `
        <div style="margin-top:0.85rem;">
          <strong style="font-size:0.84rem;">${lang === 'en' ? 'PowerShell Environment Commands' : 'Perintah Environment (PowerShell)'}</strong>
          <div class="code-copy-box">
            <pre id="connectEnvPre" class="mono">${escapeHtml(envLines.join('\n'))}</pre>
            <button id="copyConnectEnvBtn" type="button" class="btn btn-sm">${escapeHtml(t('btn_copy'))}</button>
          </div>
        </div>` : ''}

      <div style="margin-top:0.85rem;">
        <strong style="font-size:0.84rem;">${lang === 'en' ? 'Apply Automatically via CLI (Atomic Merge + Backup)' : 'Tulis Otomatis via CLI (Atomic Merge + Backup)'}</strong>
        <div class="code-copy-box">
          <pre id="connectWriteCmdPre" class="mono">${escapeHtml(cliWriteCmd)}</pre>
          <button id="copyConnectWriteBtn" type="button" class="btn btn-sm">${escapeHtml(t('btn_copy'))}</button>
        </div>
      </div>

      ${notes.length ? `<ul class="connect-notes">${notes.map((n) => `<li>${escapeHtml(n)}</li>`).join('')}</ul>` : ''}`;

    const copySnippetBtn = document.getElementById('copyConnectSnippetBtn');
    if (copySnippetBtn) {
      copySnippetBtn.addEventListener('click', () => copyText(item.snippet || '', `Snippet ${item.display_name || item.target}`));
    }
    const copyEnvBtn = document.getElementById('copyConnectEnvBtn');
    if (copyEnvBtn) {
      copyEnvBtn.addEventListener('click', () => copyText(envLines.join('\n'), 'Environment commands'));
    }
    const copyWriteBtn = document.getElementById('copyConnectWriteBtn');
    if (copyWriteBtn) {
      copyWriteBtn.addEventListener('click', () => copyText(cliWriteCmd, 'Perintah CLI connect'));
    }
  }

  async function loadConnectSnippets() {
    connectState.loading = true;
    connectState.error = '';
    renderConnectSnippets();
    const qs = new URLSearchParams({
      target: 'all',
      show_secrets: connectState.showSecrets ? 'true' : 'false'
    });
    const res = await api(`/api/connect/snippets?${qs.toString()}`);
    connectState.loading = false;
    if (res.ok) {
      connectState.data = res.data;
      connectState.error = '';
    } else {
      connectState.error = (res.data && res.data.error) || (lang === 'en' ? 'Failed to load connect snippets.' : 'Gagal memuat snippet konfigurasi.');
    }
    renderConnectSnippets();
  }

  function renderSecurityStatusError(message) {
    const hardBox = document.getElementById('secHardeningBox');
    const f2bBox = document.getElementById('f2bList');
    const cdpBox = document.getElementById('cdpProfilesList');
    if (hardBox) {
      hardBox.innerHTML = `<div class="empty-box"><div class="err" role="alert">${escapeHtml(message)}</div></div>`;
    }
    if (f2bBox) f2bBox.innerHTML = '';
    if (cdpBox) cdpBox.innerHTML = '';
  }

  function renderSecurityStatus(sec) {
    const sumBar = document.getElementById('secSummaryBar');
    const hardBox = document.getElementById('secHardeningBox');
    const f2bBox = document.getElementById('f2bList');
    const f2bMeta = document.getElementById('f2bCountMeta');
    const f2bClearBtn = document.getElementById('f2bClearAllBtn');
    const cdpBox = document.getElementById('cdpProfilesList');
    const cdpMeta = document.getElementById('cdpCountMeta');
    if (!sumBar || !hardBox || !f2bBox || !cdpBox) return;

    const f2b = (sec && sec.fail2ban) || { tracked_count: 0, banned_count: 0, entries: [] };
    const entries = Array.isArray(f2b.entries) ? f2b.entries : [];
    const hard = (sec && sec.mcp_hardening) || {};
    const cdp = Array.isArray(sec && sec.cdp_profiles) ? sec.cdp_profiles : [];
    const cdpReady = cdp.filter((p) => p.has_profile).length;

    sumBar.innerHTML = `
      <span class="pill ${f2b.banned_count > 0 ? 'pill-rose' : 'pill-teal'}">${lang === 'en' ? 'Banned IPs' : 'IP Diblokir'}: ${escapeHtml(formatInt(f2b.banned_count || 0))}</span>
      <span class="pill ${f2b.tracked_count > 0 ? 'pill-amber' : ''}">${lang === 'en' ? 'Tracked IPs' : 'IP Dipantau'}: ${escapeHtml(formatInt(f2b.tracked_count || 0))}</span>
      <span class="pill pill-cobalt">${lang === 'en' ? 'CDP Profiles' : 'Profil CDP'}: ${escapeHtml(formatInt(cdpReady))} / ${escapeHtml(formatInt(cdp.length))}</span>`;

    const idleMin = Number(hard.tunnel_idle_timeout_minutes || 0);
    const origins = Array.isArray(hard.allowed_origins) && hard.allowed_origins.length
      ? hard.allowed_origins.join(', ')
      : (lang === 'en' ? 'Localhost only (default)' : 'Localhost saja (default)');

    hardBox.innerHTML = `
      <div class="sec-kv-grid">
        <div class="sec-kv-item">
          <span class="sec-kv-label">${lang === 'en' ? 'MCP Exposure Mode' : 'Mode Eksposur MCP'}</span>
          <span class="sec-kv-val mono">${escapeHtml(hard.exposure_mode || 'direct')}</span>
        </div>
        <div class="sec-kv-item">
          <span class="sec-kv-label">Always-Allow Hints</span>
          <span class="sec-kv-val">${hard.always_allow_hints ? (lang === 'en' ? 'Enabled' : 'Aktif') : (lang === 'en' ? 'Disabled (Strict)' : 'Nonaktif (Ketat)')}</span>
        </div>
        <div class="sec-kv-item">
          <span class="sec-kv-label">${lang === 'en' ? 'Legacy Query Master Token' : 'Legacy Query Master Token'}</span>
          <span class="sec-kv-val">${hard.allow_legacy_query_master_token ? (lang === 'en' ? 'Allowed' : 'Diizinkan') : (lang === 'en' ? 'Blocked (Recommended)' : 'Diblokir (Disarankan)')}</span>
        </div>
        <div class="sec-kv-item">
          <span class="sec-kv-label">${lang === 'en' ? 'Idle Tunnel Watchdog' : 'Idle Tunnel Watchdog'}</span>
          <span class="sec-kv-val">${idleMin > 0 ? `${escapeHtml(formatInt(idleMin))} ${lang === 'en' ? 'min' : 'menit'}` : (lang === 'en' ? 'Disabled' : 'Nonaktif')}</span>
        </div>
        <div class="sec-kv-item">
          <span class="sec-kv-label">Allowed Origins</span>
          <span class="sec-kv-val mono">${escapeHtml(origins)}</span>
        </div>
      </div>`;

    if (f2bMeta) {
      f2bMeta.textContent = lang === 'en'
        ? `${f2b.banned_count || 0} banned / ${f2b.tracked_count || 0} tracked`
        : `${f2b.banned_count || 0} diblokir / ${f2b.tracked_count || 0} dipantau`;
    }
    if (f2bClearBtn) {
      f2bClearBtn.disabled = !(f2b.tracked_count > 0 || entries.length > 0);
    }

    if (!entries.length) {
      f2bBox.innerHTML = `<div class="empty-box">${lang === 'en' ? 'No IPs currently tracked for auth failures or path probes.' : 'Belum ada IP yang tercatat gagal autentikasi atau probe path.'}</div>`;
    } else {
      f2bBox.innerHTML = entries.map((e) => {
        const badge = e.banned
          ? `<span class="pill pill-rose">${lang === 'en' ? 'BANNED' : 'DIBLOKIR'} (${escapeHtml(formatInt(e.remaining_ban_secs || 0))}s)</span>`
          : `<span class="pill pill-amber">${lang === 'en' ? 'Tracked' : 'Dipantau'}</span>`;
        return `
          <div class="item-row">
            <div class="item-main">
              <strong class="mono">${escapeHtml(e.ip)}</strong> ${badge}
              <div class="muted" style="font-size:0.8rem;">${lang === 'en' ? 'Failures in window' : 'Gagal dalam window'}: ${escapeHtml(formatInt(e.fails_in_window || 0))}</div>
            </div>
            <div class="item-actions">
              <button type="button" class="btn btn-sm" data-f2b-unban="${escapeHtml(e.ip)}">${lang === 'en' ? 'Unban' : 'Buka Blokir'}</button>
            </div>
          </div>`;
      }).join('');
    }

    if (cdpMeta) {
      cdpMeta.textContent = lang === 'en'
        ? `${cdpReady} of ${cdp.length} configured`
        : `${cdpReady} dari ${cdp.length} akun siap`;
    }
    if (!cdp.length) {
      cdpBox.innerHTML = `<div class="empty-box">${lang === 'en' ? 'No accounts in cookie pool yet. Add an account in Accounts & Routing first.' : 'Belum ada akun di cookie pool. Tambahkan akun di tab Akun & Routing terlebih dahulu.'}</div>`;
    } else {
      cdpBox.innerHTML = cdp.map((p) => {
        const statusPill = p.has_profile
          ? `<span class="pill pill-teal">${lang === 'en' ? 'Profile Saved' : 'Profil Tersimpan'}</span>`
          : `<span class="pill pill-amber">${lang === 'en' ? 'No CDP Profile' : 'Belum Login CDP'}</span>`;
        const cdPill = p.in_cooldown
          ? `<span class="pill pill-rose">${lang === 'en' ? 'Renew Cooldown' : 'Cooldown Renew'}</span>`
          : '';
        return `
          <div class="item-row">
            <div class="item-main">
              <strong>${escapeHtml(p.label || p.account_id)}</strong> ${statusPill} ${cdPill}
              <div class="muted mono" style="font-size:0.78rem;">${escapeHtml(p.account_id)}</div>
            </div>
            <div class="item-actions">
              ${!p.has_profile ? `<button type="button" class="btn btn-sm" data-copy-cdp-cmd="${escapeHtml(p.account_id)}">${lang === 'en' ? 'Copy cdp-login' : 'Salin cdp-login'}</button>` : ''}
            </div>
          </div>`;
      }).join('');
    }
  }

  async function refreshSecurityStatus() {
    const res = await api('/api/security/status');
    if (res.ok) {
      liveState.security = res.data;
      renderSecurityStatus(res.data);
    } else {
      renderSecurityStatusError((res.data && res.data.error) || 'Gagal memuat status keamanan.');
    }
  }

  // Wave 3 listeners
  const connectTabsEl = document.getElementById('connectTargetTabs');
  if (connectTabsEl) {
    connectTabsEl.addEventListener('click', (ev) => {
      const btn = ev.target.closest('[data-connect-target]');
      if (!btn) return;
      connectState.target = btn.getAttribute('data-connect-target') || 'claude';
      if (!connectState.data) loadConnectSnippets();
      else renderConnectSnippets();
    });
    connectTabsEl.addEventListener('keydown', (ev) => {
      if (ev.key !== 'ArrowLeft' && ev.key !== 'ArrowRight') return;
      const tabs = Array.from(connectTabsEl.querySelectorAll('[data-connect-target]'));
      if (!tabs.length) return;
      const idx = tabs.findIndex((b) => b.getAttribute('data-connect-target') === connectState.target);
      const nextIdx = ev.key === 'ArrowRight'
        ? (idx + 1) % tabs.length
        : (idx - 1 + tabs.length) % tabs.length;
      ev.preventDefault();
      connectState.target = tabs[nextIdx].getAttribute('data-connect-target') || 'claude';
      tabs[nextIdx].focus();
      if (!connectState.data) loadConnectSnippets();
      else renderConnectSnippets();
    });
  }

  const connectSecretsChk = document.getElementById('connectShowSecrets');
  if (connectSecretsChk) {
    connectSecretsChk.addEventListener('change', () => {
      connectState.showSecrets = connectSecretsChk.checked;
      loadConnectSnippets();
    });
  }

  const connectRefreshBtn = document.getElementById('connectRefreshBtn');
  if (connectRefreshBtn) {
    connectRefreshBtn.addEventListener('click', () => loadConnectSnippets());
  }

  const mcpTokTtlSel = document.getElementById('mcpTokTtlSelect');
  if (mcpTokTtlSel) {
    mcpTokTtlSel.addEventListener('change', () => {
      const customWrap = document.getElementById('mcpTokCustomWrap');
      const isCustom = mcpTokTtlSel.value === 'custom';
      if (customWrap) customWrap.classList.toggle('hidden', !isCustom);
      if (isCustom) {
        const inp = document.getElementById('mcpTokCustomInput');
        if (inp) inp.focus();
      }
    });
  }

  const mcpTokForm = document.getElementById('mcpTokenForm');
  if (mcpTokForm) {
    mcpTokForm.addEventListener('submit', async (ev) => {
      ev.preventDefault();
      const btn = document.getElementById('mcpTokIssueBtn');
      const errEl = document.getElementById('mcpTokErr');
      const resBox = document.getElementById('mcpTokResult');
      const valPre = document.getElementById('mcpTokValue');
      const metaEl = document.getElementById('mcpTokMeta');
      if (errEl) errEl.textContent = '';

      const ttlSelVal = document.getElementById('mcpTokTtlSelect').value;
      const ttl = ttlSelVal === 'custom'
        ? document.getElementById('mcpTokCustomInput').value.trim()
        : ttlSelVal;
      if (!ttl) {
        if (errEl) errEl.textContent = lang === 'en' ? 'Enter a custom TTL duration (e.g. 90m).' : 'Masukkan durasi TTL kustom (contoh: 90m).';
        return;
      }
      const scope = document.getElementById('mcpTokScopeSelect').value;
      const ip = document.getElementById('mcpTokIpInput').value.trim();
      const body = { ttl, scope };
      if (ip) body.ip = ip;

      if (btn) btn.disabled = true;
      const res = await api('/api/security/mcp-token', {
        method: 'POST',
        body: JSON.stringify(body)
      });
      if (btn) btn.disabled = false;

      if (!res.ok) {
        if (errEl) errEl.textContent = (res.data && res.data.error) || (lang === 'en' ? 'Failed to issue TTL token.' : 'Gagal membuat token TTL.');
        return;
      }

      lastIssuedMcpToken = res.data.token || '';
      if (valPre) valPre.textContent = lastIssuedMcpToken;
      if (metaEl) {
        const expDate = res.data.expires_at ? new Date(res.data.expires_at * 1000).toLocaleString() : '-';
        const ipPart = res.data.ip ? ` · IP: ${res.data.ip}` : '';
        metaEl.textContent = `Scope: ${res.data.scope || scope}${ipPart} · ${lang === 'en' ? 'Expires' : 'Kedaluwarsa'}: ${expDate}`;
      }
      if (resBox) resBox.classList.remove('hidden');
      showToast(lang === 'en' ? 'MCP TTL token issued' : 'Token MCP TTL berhasil dibuat', 'ok');
    });
  }

  const copyMcpTokBtn = document.getElementById('copyMcpTokBtn');
  if (copyMcpTokBtn) {
    copyMcpTokBtn.addEventListener('click', () => copyText(lastIssuedMcpToken, 'Token MCP TTL'));
  }
  const copyMcpAuthHeaderBtn = document.getElementById('copyMcpAuthHeaderBtn');
  if (copyMcpAuthHeaderBtn) {
    copyMcpAuthHeaderBtn.addEventListener('click', () => {
      if (!lastIssuedMcpToken) return;
      copyText(`Authorization: Bearer ${lastIssuedMcpToken}`, 'Header Authorization');
    });
  }
  const mcpTokClearBtn = document.getElementById('mcpTokClearBtn');
  if (mcpTokClearBtn) {
    mcpTokClearBtn.addEventListener('click', () => {
      lastIssuedMcpToken = '';
      const valPre = document.getElementById('mcpTokValue');
      const resBox = document.getElementById('mcpTokResult');
      if (valPre) valPre.textContent = '';
      if (resBox) resBox.classList.add('hidden');
    });
  }

  const secRefreshBtn = document.getElementById('secRefreshBtn');
  if (secRefreshBtn) {
    secRefreshBtn.addEventListener('click', async () => {
      secRefreshBtn.disabled = true;
      await refreshSecurityStatus();
      secRefreshBtn.disabled = false;
      showToast(lang === 'en' ? 'Security status refreshed' : 'Status keamanan diperbarui', 'ok');
    });
  }

  const f2bClearAllBtn = document.getElementById('f2bClearAllBtn');
  if (f2bClearAllBtn) {
    f2bClearAllBtn.addEventListener('click', async () => {
      f2bClearAllBtn.disabled = true;
      const res = await api('/api/security/fail2ban/unban', {
        method: 'POST',
        body: JSON.stringify({ clear_all: true })
      });
      if (res.ok) {
        showToast(lang === 'en' ? `Cleared ${res.data.removed || 0} Fail2Ban entries` : `${res.data.removed || 0} entri Fail2Ban dibersihkan`, 'ok');
        await refreshSecurityStatus();
      } else {
        showToast((res.data && res.data.error) || 'Gagal membuka blokir', 'err');
        f2bClearAllBtn.disabled = false;
      }
    });
  }

  const securityCardEl = document.getElementById('securityStatusCard');
  if (securityCardEl) {
    securityCardEl.addEventListener('click', async (ev) => {
      const unbanBtn = ev.target.closest('[data-f2b-unban]');
      if (unbanBtn) {
        const ip = unbanBtn.getAttribute('data-f2b-unban');
        unbanBtn.disabled = true;
        const res = await api('/api/security/fail2ban/unban', {
          method: 'POST',
          body: JSON.stringify({ ip })
        });
        if (res.ok) {
          showToast(lang === 'en' ? `Unbanned ${ip}` : `Blokir ${ip} dibuka`, 'ok');
          await refreshSecurityStatus();
        } else {
          showToast((res.data && res.data.error) || `Gagal membuka blokir ${ip}`, 'err');
          unbanBtn.disabled = false;
        }
        return;
      }

      const cdpBtn = ev.target.closest('[data-copy-cdp-cmd]');
      if (cdpBtn) {
        const accId = cdpBtn.getAttribute('data-copy-cdp-cmd');
        copyText(`.\\target\\release\\gemini-omni.exe cdp-login --account ${accId}`, 'Perintah cdp-login');
      }
    });
  }

  async function init() {
    applyTheme(localStorage.getItem('omni_theme') || 'light');
    applyLang(lang);
    const info = await api('/api/auth/info');
    if (info.ok && info.data.totp_enabled) {
      document.getElementById('totpWrap').classList.remove('hidden');
    }
    const me = await api('/api/me');
    if (me.ok) {
      csrfToken = me.data.csrf_token || '';
      showApp();
    }
  }

  init();
})();

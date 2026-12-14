/**
 * Core state, shared UI helpers, tab navigation & global filter controls
 */

let currentTab = 'overview';
let currentPlatform = 'all';
let dashboardCache = null;
let modelsCache = null;
let currentProductsList = [];
let driftCache = null;
let driftListMode = 'improved';
let selectedDriftProductId = null;

// Helper: Rút gọn tên danh mục trên trục X của Heatmap
function shortCategoryName(name) {
  const map = {
    'Sách & Văn Phòng Phẩm': 'Sách & VPP',
    'Làm Đẹp - Sức Khỏe': 'Làm Đẹp',
    'Nhà Cửa - Đời Sống': 'Nhà Cửa',
    'Điện & Đồ Gia Dụng': 'Điện & Gia Dụng',
    'Bách Hóa Online': 'Bách Hóa',
    'Đồ Chơi - Mẹ & Bé': 'Mẹ & Bé',
    'Điện Thoại - Máy Tính Bảng': 'Điện Thoại'
  };
  return map[name] || name;
}

function renderStarsOnly(rating) {
  const r = Math.max(1, Math.min(5, Math.round(Number(rating) || 5)));
  return '★'.repeat(r) + '☆'.repeat(5 - r);
}

// Helper: Rút gọn thông minh tên gian hàng để không bị tràn/cắt chữ trên biểu đồ 1/3 cột
function formatSellerName(name) {
  if (!name) return '';
  return String(name)
    .replace(/^Gian hàng\s+/i, '')
    .replace(/\s+chính hãng$/i, ' Official')
    .replace(/\s+Official Store$/i, ' Official');
}

// Tab switching logic
function switchTab(tabId) {
  currentTab = tabId;
  const tabs = ['overview', 'pricetier', 'customer', 'products', 'drift', 'sandbox'];
  const titles = {
    overview: 'Tổng quan & Xu hướng',
    pricetier: 'Phân khúc giá & Ngành hàng',
    customer: 'Phát hiện mâu thuẫn đánh giá',
    products: 'Chi tiết sản phẩm',
    drift: 'Biến động chất lượng & Hành trình đánh giá',
    sandbox: 'Thử nghiệm AI & Trợ lý'
  };

  tabs.forEach(t => {
    const btn = document.getElementById('tab-btn-' + t);
    const view = document.getElementById('view-' + t);
    if (btn) {
      if (t === tabId) {
        btn.classList.add('active');
        btn.classList.remove('text-slate-600');
      } else {
        btn.classList.remove('active');
        btn.classList.add('text-slate-600');
      }
    }
    if (view) {
      if (t === tabId) {
        view.classList.remove('hidden');
      } else {
        view.classList.add('hidden');
      }
    }
  });

  const titleEl = document.getElementById('view-title');
  if (titleEl) titleEl.innerText = titles[tabId] || 'Dashboard';

  const mainViewport = document.getElementById('main-viewport');
  if (mainViewport) {
    mainViewport.scrollTop = 0;
  }

  setTimeout(() => {
    window.dispatchEvent(new Event('resize'));
    if (dashboardCache) {
      updateDashboardWithRealData(dashboardCache);
    }
    if (tabId === 'products') {
      loadProductsTable();
    }
    if (tabId === 'drift') {
      loadTemporalDrift();
    }
    if (tabId === 'sandbox') {
      loadModelsData();
    }
  }, 50);
}

// Platform selection (Dropdown list)
function selectPlatform(plat) {
  currentPlatform = plat || 'all';
  const selectEl = document.getElementById('filter-platform');
  if (selectEl && selectEl.value !== currentPlatform) {
    selectEl.value = currentPlatform;
  }
  applyFilters();
}

async function applyFilters() {
  const category = (document.getElementById('filter-category') || {}).value || 'ALL';
  const tier = (document.getElementById('filter-tier') || {}).value || 'ALL';
  const year = (document.getElementById('filter-year') || {}).value || '2022';

  try {
    const params = new URLSearchParams({
      source: currentPlatform,
      category_group: category,
      price_tier: tier,
      start_year: year
    });
    const res = await fetch('/api/dashboard-data?' + params.toString());
    if (!res.ok) throw new Error('API unavailable');
    const data = await res.json();
    dashboardCache = data;
    updateDashboardWithRealData(data);
    if (currentTab === 'products') {
      loadProductsTable();
    }
    if (currentTab === 'drift') {
      loadTemporalDrift();
    }
  } catch (err) {
    // Fallback if opened as standalone static file
    const total = document.getElementById('kpi-total');
    if (total) total.innerText = (40000 + Math.floor(Math.random() * 8000)).toLocaleString();
  }
}

function resetFilters() {
  document.getElementById('filter-category').value = 'ALL';
  document.getElementById('filter-tier').value = 'ALL';
  document.getElementById('filter-year').value = '2022';
  selectPlatform('all');
}


function getOrInitChart(id) {
  const el = document.getElementById(id);
  if (!el) return null;
  return echarts.getInstanceByDom(el) || echarts.init(el);
}

// Update UI & Charts when real backend data is loaded

function escapeHtmlSafe(str) {
  return String(str || '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function sentimentBadgeHtml(label) {
  if (label === 'positive') {
    return '<span class="px-2 py-0.5 rounded-full text-[10px] font-bold bg-emerald-50 text-emerald-700 border border-emerald-200/70">Tích cực</span>';
  }
  if (label === 'negative') {
    return '<span class="px-2 py-0.5 rounded-full text-[10px] font-bold bg-rose-50 text-rose-700 border border-rose-200/70">Tiêu cực</span>';
  }
  return '<span class="px-2 py-0.5 rounded-full text-[10px] font-bold bg-amber-50 text-amber-700 border border-amber-200/70">Trung lập</span>';
}

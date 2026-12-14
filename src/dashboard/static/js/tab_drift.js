/**
 * Tab 5: Temporal Product Quality Drift & Repeat Customer Journey
 */

async function loadTemporalDrift() {
  const category = (document.getElementById('filter-category') || {}).value || 'ALL';
  const tier = (document.getElementById('filter-tier') || {}).value || 'ALL';
  const direction = (document.getElementById('drift-journey-direction') || {}).value || 'changed';
  const textOnlyEl = document.getElementById('drift-journey-text-only');
  const textOnly = textOnlyEl ? textOnlyEl.checked : true;

  try {
    const params = new URLSearchParams({
      source: currentPlatform,
      category_group: category,
      price_tier: tier,
      direction: direction,
      text_only: String(textOnly),
      limit: '50'
    });
    const res = await fetch('/api/temporal-drift?' + params.toString());
    if (!res.ok) throw new Error('Temporal drift API failed');
    const data = await res.json();
    driftCache = data;
    renderTemporalDrift(data);
  } catch (err) {
    const listEl = document.getElementById('drift-journey-list');
    if (listEl) {
      listEl.innerHTML = '<div class="text-xs text-rose-500 text-center py-8">Không thể tải dữ liệu biến động theo thời gian.</div>';
    }
  }
}

function renderTemporalDrift(data) {
  const ps = data.product_drift_summary || {};
  const js = data.journey_summary || {};

  // 1. Update 4 KPI Cards
  const setTxt = (id, val) => {
    const el = document.getElementById(id);
    if (el) el.innerText = val;
  };
  setTxt('drift-kpi-prod-imp', Number(ps.improved_count || 0).toLocaleString('en-US'));
  setTxt('drift-kpi-prod-imp-sub', `Trên ${Number(ps.total_eligible || 0).toLocaleString('en-US')} sản phẩm`);
  setTxt('drift-kpi-prod-dec', Number(ps.declined_count || 0).toLocaleString('en-US'));
  setTxt('drift-kpi-prod-dec-sub', `Ổn định: ${Number(ps.stable_count || 0).toLocaleString('en-US')} sản phẩm`);

  setTxt('drift-kpi-cust-imp', Number(js.improved_count || 0).toLocaleString('en-US'));
  setTxt('drift-kpi-cust-imp-sub', `${js.improved_pct || 0}% cặp mua lại`);
  setTxt('drift-kpi-cust-dec', Number(js.declined_count || 0).toLocaleString('en-US'));
  setTxt('drift-kpi-cust-dec-sub', `${js.declined_pct || 0}% cặp mua lại`);

  // Lazada notice banner
  const noticeEl = document.getElementById('drift-lazada-notice');
  if (noticeEl) {
    if (js.lazada_notice) noticeEl.classList.remove('hidden');
    else noticeEl.classList.add('hidden');
  }

  // 2. Populate Product Selector Dropdown
  const selectEl = document.getElementById('drift-product-select');
  const pool = [...(data.top_improved_products || []), ...(data.top_declined_products || []), ...(data.selector_products || [])];
  const seen = new Set();
  const uniqueProds = [];
  pool.forEach(p => {
    if (p && p.product_id && !seen.has(p.product_id)) {
      seen.add(p.product_id);
      uniqueProds.push(p);
    }
  });

  if (selectEl) {
    if (uniqueProds.length === 0) {
      selectEl.innerHTML = '<option value="">Không có sản phẩm đủ dữ liệu</option>';
    } else {
      selectEl.innerHTML = uniqueProds.map(p => {
        const sign = p.rating_delta >= 0 ? '+' : '';
        const shortName = String(p.product_name || '').slice(0, 46);
        return `<option value="${escapeHtmlSafe(p.product_id)}">${escapeHtmlSafe(shortName)} (${sign}${p.rating_delta}★)</option>`;
      }).join('');

      if (!selectedDriftProductId || !seen.has(selectedDriftProductId)) {
        selectedDriftProductId = uniqueProds[0].product_id;
      }
      selectEl.value = selectedDriftProductId;
      loadProductDriftTimeline(selectedDriftProductId);
    }
  }

  // 3. Render Top Improved / Declined List
  renderDriftProductsList();

  // 4. Render 5x5 Transition Matrix Heatmap
  renderTransitionMatrix(data.transition_matrix || []);

  // 5. Render Before vs After Journey Cards
  renderJourneyPairsList(data.journey_pairs || []);
}

function switchDriftListMode(mode) {
  driftListMode = mode;
  const btnImp = document.getElementById('drift-list-btn-improved');
  const btnDec = document.getElementById('drift-list-btn-declined');
  if (btnImp && btnDec) {
    if (mode === 'improved') {
      btnImp.className = 'px-2.5 py-1 rounded-lg bg-white text-emerald-600 shadow-sm transition';
      btnDec.className = 'px-2.5 py-1 rounded-lg text-slate-500 hover:text-rose-600 transition';
    } else {
      btnDec.className = 'px-2.5 py-1 rounded-lg bg-white text-rose-600 shadow-sm transition';
      btnImp.className = 'px-2.5 py-1 rounded-lg text-slate-500 hover:text-emerald-600 transition';
    }
  }
  renderDriftProductsList();
}

function renderDriftProductsList() {
  const container = document.getElementById('drift-products-list');
  if (!container || !driftCache) return;
  const items = driftListMode === 'improved'
    ? (driftCache.top_improved_products || [])
    : (driftCache.top_declined_products || []);

  if (items.length === 0) {
    container.innerHTML = '<div class="text-xs text-slate-400 text-center py-10">Không có sản phẩm phù hợp với bộ lọc hiện tại.</div>';
    return;
  }

  container.innerHTML = items.map(p => {
    const isImp = p.rating_delta >= 0;
    const isSelected = String(p.product_id) === String(selectedDriftProductId);
    const deltaSign = p.rating_delta >= 0 ? '+' : '';
    const negSign = p.neg_pct_delta >= 0 ? '+' : '';
    const badgeCls = isImp
      ? 'bg-emerald-50 text-emerald-700 border-emerald-200'
      : 'bg-rose-50 text-rose-700 border-rose-200';
    const borderCls = isSelected
      ? 'border-rose-400 bg-rose-50/40 ring-1 ring-rose-200'
      : 'border-slate-100 hover:border-rose-200 bg-slate-50/40 hover:bg-white';

    return `
      <div onclick="selectDriftProduct('${escapeHtmlSafe(p.product_id)}')" class="p-3 rounded-xl border ${borderCls} cursor-pointer transition">
        <div class="flex items-start justify-between gap-2">
          <div class="min-w-0">
            <div class="text-xs font-bold text-slate-800 truncate" title="${escapeHtmlSafe(p.product_name)}">${escapeHtmlSafe(p.product_name)}</div>
            <div class="text-[11px] text-slate-400 mt-0.5">${escapeHtmlSafe(p.category_group)} • ${Number(p.total_reviews).toLocaleString('en-US')} đánh giá</div>
          </div>
          <span class="px-2 py-0.5 rounded-lg border text-[11px] font-bold font-mono shrink-0 ${badgeCls}">
            ${deltaSign}${p.rating_delta.toFixed(2)}★
          </span>
        </div>
        <div class="flex items-center justify-between text-[11px] mt-2 pt-2 border-t border-slate-100">
          <span class="text-slate-600 font-medium">Sao TB: <b class="text-slate-700">${p.early_avg_rating.toFixed(2)}★</b> → <b class="${isImp ? 'text-emerald-600' : 'text-rose-600'}">${p.late_avg_rating.toFixed(2)}★</b></span>
          <span class="text-slate-500">% Tiêu cực: ${p.early_neg_pct}% → <b class="${p.neg_pct_delta <= 0 ? 'text-emerald-600' : 'text-rose-600'}">${p.late_neg_pct}% (${negSign}${p.neg_pct_delta}%)</b></span>
        </div>
      </div>
    `;
  }).join('');
}

function selectDriftProduct(productId) {
  selectedDriftProductId = productId;
  const selectEl = document.getElementById('drift-product-select');
  if (selectEl) selectEl.value = productId;
  renderDriftProductsList();
  loadProductDriftTimeline(productId);
}

async function loadProductDriftTimeline(productId) {
  if (!productId) return;
  selectedDriftProductId = productId;
  const chart = getOrInitChart('chart-product-drift-timeline');
  if (!chart) return;

  try {
    const res = await fetch('/api/product/' + encodeURIComponent(productId) + '/drift-timeline');
    if (!res.ok) throw new Error('Timeline API failed');
    const data = await res.json();
    const rows = data.timeline || [];

    chart.setOption({
      tooltip: {
        trigger: 'axis',
        axisPointer: { type: 'cross' }
      },
      legend: {
        top: 0,
        left: 'center',
        itemGap: 20,
        textStyle: { color: '#64748b', fontSize: 11, fontWeight: 500 }
      },
      grid: { top: 52, right: 54, bottom: 28, left: 48 },
      xAxis: {
        type: 'category',
        data: rows.map(r => r.quarter),
        axisLabel: { color: '#64748b', fontSize: 11 }
      },
      yAxis: [
        {
          type: 'value',
          name: 'Sao TB',
          nameGap: 14,
          min: 1,
          max: 5,
          nameTextStyle: { color: '#d97706', fontSize: 11, fontWeight: 600 },
          axisLabel: { color: '#94a3b8', formatter: '{value}★' },
          splitLine: { lineStyle: { color: '#f1f5f9' } }
        },
        {
          type: 'value',
          name: '% Tiêu cực',
          nameGap: 14,
          min: 0,
          max: v => Math.max(25, Math.ceil((v.max || 20) / 5) * 5),
          nameTextStyle: { color: '#e11d48', fontSize: 11, fontWeight: 600 },
          axisLabel: { color: '#94a3b8', formatter: '{value}%' },
          splitLine: { show: false }
        }
      ],
      series: [
        {
          name: 'Điểm sao TB',
          type: 'line',
          smooth: true,
          yAxisIndex: 0,
          symbolSize: 7,
          itemStyle: { color: '#f59e0b' },
          lineStyle: { width: 3, color: '#f59e0b' },
          data: rows.map(r => r.avg_rating)
        },
        {
          name: '% Tiêu cực',
          type: 'line',
          smooth: true,
          yAxisIndex: 1,
          symbolSize: 6,
          itemStyle: { color: '#f43f5e' },
          lineStyle: { width: 2.5, type: 'dashed', color: '#f43f5e' },
          areaStyle: { color: 'rgba(244, 63, 94, 0.08)' },
          data: rows.map(r => r.negative_pct)
        }
      ]
    }, true);
  } catch (err) {
    // Ignore transient errors
  }
}

function renderTransitionMatrix(matrixData) {
  const chart = getOrInitChart('chart-transition-matrix');
  if (!chart) return;
  const starLabels = ['1★', '2★', '3★', '4★', '5★'];
  // Cap visualMap color scale at non-5->5 max so off-diagonal transitions stay visually distinguishable
  const offDiagMax = Math.max(10, ...matrixData.filter(d => !(d[0] === 4 && d[1] === 4)).map(d => d[2] || 0));

  chart.setOption({
    tooltip: {
      position: 'top',
      formatter: p => {
        const firstS = starLabels[p.data[1]];
        const lastS = starLabels[p.data[0]];
        const cnt = Number(p.data[2] || 0).toLocaleString('en-US');
        const trend = p.data[0] > p.data[1]
          ? '<span style="color:#059669;font-weight:700">Cải thiện ↑</span>'
          : (p.data[0] < p.data[1]
            ? '<span style="color:#e11d48;font-weight:700">Suy giảm ↓</span>'
            : '<span style="color:#64748b">Giữ nguyên</span>');
        return `Lần đầu <b>${firstS}</b> → Lần sau <b>${lastS}</b><br/>Số cặp: <b>${cnt}</b> (${trend})`;
      }
    },
    grid: { top: 14, right: 20, bottom: 68, left: 52 },
    xAxis: {
      type: 'category',
      name: 'Lần sau',
      nameLocation: 'middle',
      nameGap: 26,
      nameTextStyle: { color: '#64748b', fontSize: 11, fontWeight: 600 },
      data: starLabels,
      axisLabel: { color: '#475569', fontWeight: 600 }
    },
    yAxis: {
      type: 'category',
      name: 'Lần đầu',
      nameLocation: 'middle',
      nameGap: 32,
      nameTextStyle: { color: '#64748b', fontSize: 11, fontWeight: 600 },
      data: starLabels,
      axisLabel: { color: '#475569', fontWeight: 600 }
    },
    visualMap: {
      min: 0,
      max: offDiagMax,
      orient: 'horizontal',
      left: 'center',
      bottom: 2,
      itemWidth: 12,
      itemHeight: 130,
      text: [`≥${offDiagMax}`, '0'],
      textStyle: { color: '#64748b', fontSize: 10 },
      inRange: { color: ['#fff1f2', '#fda4af', '#e11d48'] }
    },
    series: [{
      type: 'heatmap',
      data: matrixData,
      label: {
        show: true,
        formatter: p => p.data[2] > 0 ? Number(p.data[2]).toLocaleString('en-US') : '·',
        color: '#1e293b',
        fontWeight: 600,
        fontSize: 11
      },
      emphasis: { itemStyle: { shadowBlur: 8, shadowColor: 'rgba(0,0,0,0.2)' } }
    }]
  }, true);
}

function renderJourneyPairsList(pairs) {
  const container = document.getElementById('drift-journey-list');
  if (!container) return;

  if (!pairs || pairs.length === 0) {
    container.innerHTML = '<div class="text-xs text-slate-400 text-center py-10">Không có cặp đánh giá lặp lại nào khớp bộ lọc hiện tại. Hãy thử bỏ chọn "Đủ văn bản cả 2 lần" hoặc đổi sàn sang Tiki.</div>';
    return;
  }

  container.innerHTML = pairs.map(item => {
    const isImp = item.rating_delta > 0;
    const isDec = item.rating_delta < 0;
    const deltaSign = item.rating_delta > 0 ? '+' : '';
    const pillCls = isImp
      ? 'bg-emerald-100 text-emerald-700'
      : (isDec ? 'bg-rose-100 text-rose-700' : 'bg-slate-100 text-slate-600');
    const firstTxt = item.first_text ? escapeHtmlSafe(item.first_text) : '<span class="italic text-slate-400">(Khách chỉ chấm sao, không viết bình luận)</span>';
    const lastTxt = item.last_text ? escapeHtmlSafe(item.last_text) : '<span class="italic text-slate-400">(Khách chỉ chấm sao, không viết bình luận)</span>';

    return `
      <div class="p-3.5 rounded-xl border border-rose-100/80 bg-white hover:border-rose-200 transition space-y-2.5">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="min-w-0 flex-1">
            <div class="text-xs font-bold text-slate-800 truncate" title="${escapeHtmlSafe(item.product_name)}">${escapeHtmlSafe(item.product_name)}</div>
            <div class="text-[11px] text-slate-400 mt-0.5">
              Khách: <b class="text-slate-600">${escapeHtmlSafe(item.customer_name)}</b> • ${escapeHtmlSafe(item.category_group)}
            </div>
          </div>
          <div class="flex items-center gap-1.5 shrink-0">
            <span class="px-2 py-0.5 rounded-lg bg-slate-100 text-slate-600 text-[11px] font-semibold">+${item.days_gap} ngày</span>
            <span class="px-2 py-0.5 rounded-lg text-[11px] font-bold font-mono ${pillCls}">
              ${item.first_rating}★ → ${item.last_rating}★ (${deltaSign}${item.rating_delta})
            </span>
          </div>
        </div>

        <div class="grid grid-cols-1 md:grid-cols-2 gap-2.5 text-xs">
          <div class="p-2.5 rounded-xl bg-slate-50 border border-slate-100">
            <div class="flex items-center justify-between mb-1">
              <span class="text-[11px] font-bold text-slate-500">Lần đầu • ${escapeHtmlSafe(item.first_date)}</span>
              <div class="flex items-center gap-1.5">
                <span class="text-amber-500 text-[11px]">${renderStarsOnly(item.first_rating)}</span>
                ${sentimentBadgeHtml(item.first_label)}
              </div>
            </div>
            <p class="text-slate-700 leading-relaxed">${firstTxt}</p>
          </div>

          <div class="p-2.5 rounded-xl ${isImp ? 'bg-emerald-50/40 border-emerald-100' : (isDec ? 'bg-rose-50/40 border-rose-100' : 'bg-slate-50 border-slate-100')} border">
            <div class="flex items-center justify-between mb-1">
              <span class="text-[11px] font-bold ${isImp ? 'text-emerald-700' : (isDec ? 'text-rose-700' : 'text-slate-500')}">Lần sau • ${escapeHtmlSafe(item.last_date)}</span>
              <div class="flex items-center gap-1.5">
                <span class="text-amber-500 text-[11px]">${renderStarsOnly(item.last_rating)}</span>
                ${sentimentBadgeHtml(item.last_label)}
              </div>
            </div>
            <p class="text-slate-700 leading-relaxed">${lastTxt}</p>
          </div>
        </div>
      </div>
    `;
  }).join('');
}

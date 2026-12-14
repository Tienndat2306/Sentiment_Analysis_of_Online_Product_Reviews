/**
 * Tab 4: Products table, drill-down modal & CSV export
 */

async function loadProductsTable() {
  const category = (document.getElementById('filter-category') || {}).value || 'ALL';
  const tier = (document.getElementById('filter-tier') || {}).value || 'ALL';
  const search = (document.getElementById('prod-search') || {}).value || '';
  const sortBy = (document.getElementById('prod-sort') || {}).value || 'total_reviews';
  const anomaly = (document.getElementById('prod-anomaly') || {}).checked || false;

  try {
    const params = new URLSearchParams({
      source: currentPlatform,
      category_group: category,
      price_tier: tier,
      search,
      sort_by: sortBy,
      anomaly_only: anomaly,
      limit: 100
    });
    const res = await fetch('/api/products?' + params.toString());
    if (!res.ok) return;
    const data = await res.json();
    currentProductsList = data.products || [];

    const badge = document.getElementById('prod-count-badge');
    if (badge) badge.innerText = `Hiển thị ${data.total_matched} sản phẩm`;

    const tbody = document.getElementById('table-products-body');
    if (tbody && data.products) {
      tbody.innerHTML = data.products.map(p => {
        const isTiki = String(p.source).toLowerCase() === 'tiki';
        const srcBadge = isTiki
          ? '<span class="px-2 py-0.5 rounded text-[10px] font-bold bg-sky-100 text-sky-700">Tiki</span>'
          : '<span class="px-2 py-0.5 rounded text-[10px] font-bold bg-pink-100 text-pink-700">Lazada</span>';
        const statusBadge = p.is_anomaly_negative
          ? '<span class="px-2 py-0.5 rounded-full text-[10px] font-semibold bg-rose-100 text-rose-700">Cảnh báo</span>'
          : '<span class="px-2 py-0.5 rounded-full text-[10px] font-semibold bg-emerald-100 text-emerald-700">Tốt</span>';
        const safeName = (p.product_name || '').replace(/'/g, '');
        return `
          <tr onclick="openProductDrilldown('${p.product_id}', '${safeName}')" class="hover:bg-rose-50/50 cursor-pointer transition">
            <td class="py-3 px-4">${srcBadge}</td>
            <td class="py-3 px-4 font-semibold text-slate-800 max-w-[340px] truncate" title="${p.product_name}">${p.product_name}</td>
            <td class="py-3 px-4 text-slate-500">${p.category_group}</td>
            <td class="py-3 px-4 text-right font-mono">${Number(p.total_reviews).toLocaleString('en-US')}</td>
            <td class="py-3 px-4 text-right font-mono font-bold text-amber-500">${Number(p.avg_rating).toFixed(1)} ★</td>
            <td class="py-3 px-4 text-right font-mono text-emerald-600 font-bold">${Number(p.text_positive_pct).toFixed(1)}%</td>
            <td class="py-3 px-4 text-right font-mono text-rose-500 font-bold">${Number(p.text_negative_pct).toFixed(1)}%</td>
            <td class="py-3 px-4 text-center">${statusBadge}</td>
          </tr>
        `;
      }).join('');
    }
  } catch (e) {
    // Keep default rows if offline
  }
}

async function openProductDrilldown(productId, productName) {
  const modal = document.getElementById('drilldown-modal');
  if (!modal) return;
  modal.classList.remove('hidden');
  document.getElementById('modal-prod-title').innerText = `${productName} (ID: ${productId})`;
  document.getElementById('modal-prod-sub').innerText = 'Đang tải danh sách bình luận thực tế...';
  document.getElementById('modal-reviews-list').innerHTML = '';

  try {
    const res = await fetch(`/api/product/${productId}/reviews?limit=40`);
    if (!res.ok) return;
    const data = await res.json();
    document.getElementById('modal-prod-sub').innerText = `Tổng số đánh giá có nhận xét chi tiết: ${data.total_usable_reviews} (Ưu tiên hiển thị các đánh giá mâu thuẫn lên đầu)`;

    document.getElementById('modal-reviews-list').innerHTML = data.reviews.map(r => `
      <div class="p-3.5 rounded-xl bg-slate-50 border ${r.is_conflict ? 'border-rose-200 bg-rose-50/40' : 'border-slate-200/80'} flex flex-col gap-1.5">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="flex items-center gap-2">
            <span class="text-amber-500 font-bold tracking-wider">${renderStarsOnly(r.rating)}</span>
            <span class="px-2 py-0.5 rounded-full text-[10px] font-semibold ${r.label_final === 'positive' ? 'bg-emerald-100 text-emerald-700' : r.label_final === 'negative' ? 'bg-rose-100 text-rose-700' : 'bg-amber-100 text-amber-700'}">
              ${r.label_final.toUpperCase()}
            </span>
            ${r.is_conflict ? '<span class="px-2 py-0.5 rounded-full bg-rose-100 text-rose-700 text-[10px] font-bold">Mâu thuẫn Sao & Bình luận</span>' : ''}
          </div>
          <div class="text-[11px] font-mono text-slate-400">
            Nguồn: <span class="text-rose-500 font-semibold">${r.prediction_source}</span> • Ngày: ${r.created_at}
          </div>
        </div>
        <p class="text-slate-700 text-xs leading-relaxed font-medium">"${r.content_clean}"</p>
      </div>
    `).join('');
  } catch (e) {
    document.getElementById('modal-prod-sub').innerText = 'Không thể tải dữ liệu chi tiết.';
  }
}

function closeDrilldownModal() {
  const modal = document.getElementById('drilldown-modal');
  if (modal) modal.classList.add('hidden');
}

// Xuất danh sách sản phẩm đang lọc ở Tab 4 ra file CSV (hỗ trợ tiếng Việt UTF-8 BOM)
function exportProductsCsv() {
  if (!currentProductsList || currentProductsList.length === 0) {
    alert('Đang tải dữ liệu sản phẩm, vui lòng thử lại sau giây lát.');
    return;
  }
  const headers = [
    'Sàn TMĐT',
    'Mã Sản Phẩm',
    'Tên Sản Phẩm',
    'Ngành Hàng',
    'Phân Khúc Giá',
    'Giá Bán (VNĐ)',
    'Tổng Đánh Giá',
    'Đánh Giá Có Chữ',
    'Điểm Sao TB',
    '% Hài Lòng (Text)',
    '% Trung Lập (Text)',
    '% Phàn Nàn (Text)',
    '% Mâu Thuẫn Sao-Chữ',
    'Trạng Thái Cảnh Báo'
  ];
  const rows = currentProductsList.map(p => [
    String(p.source || '').toUpperCase(),
    `"${String(p.product_id || '')}"`,
    `"${String(p.product_name || '').replace(/"/g, '""')}"`,
    `"${String(p.category_group || '')}"`,
    `"${String(p.price_tier || '')}"`,
    Number(p.price || 0),
    Number(p.total_reviews || 0),
    Number(p.usable_text_reviews || 0),
    Number(p.avg_rating || 0).toFixed(2),
    Number(p.text_positive_pct || 0).toFixed(2),
    Number(p.text_neutral_pct || 0).toFixed(2),
    Number(p.text_negative_pct || 0).toFixed(2),
    Number(p.conflict_pct || 0).toFixed(2),
    p.is_anomaly_negative ? 'Cảnh báo' : 'Tốt'
  ]);

  const csvContent = '\uFEFF' + [headers.join(','), ...rows.map(r => r.join(','))].join('\n');
  const blob = new Blob([csvContent], { type: 'text/csv;charset=utf-8;' });
  const url = URL.createObjectURL(blob);
  const link = document.createElement('a');
  link.href = url;
  link.download = `sentiment_products_report_${currentPlatform}.csv`;
  document.body.appendChild(link);
  link.click();
  document.body.removeChild(link);
  URL.revokeObjectURL(url);
}

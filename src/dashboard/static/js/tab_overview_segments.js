/**
 * Tab 1 (Overview), Tab 2 (Price Tiers & Categories) & Tab 3 (Conflicts) rendering
 */

// Render Heatmap cố định Top 3 danh mục nhiều sản phẩm & nhiều bình luận nhất
function renderHeatmapFromCache(sourceData) {
  const data = sourceData || dashboardCache;
  if (!data || !data.heatmap || !data.categories) return;

  const chartHeatmap = getOrInitChart('chart-heatmap');
  if (!chartHeatmap) return;

  const topK = 3;

  // Xếp hạng danh mục theo điểm tổng hợp: 50% tỷ trọng Số sản phẩm + 50% tỷ trọng Số bình luận
  const cats = data.categories || [];
  const maxProd = Math.max(1, ...cats.map(c => c.total_products || 0));
  const maxRev = Math.max(1, ...cats.map(c => c.total_reviews || 0));

  const rankedCats = [...cats]
    .map(c => ({
      ...c,
      combinedScore: (c.total_products / maxProd) * 0.5 + (c.total_reviews / maxRev) * 0.5
    }))
    .sort((a, b) => b.combinedScore - a.combinedScore)
    .slice(0, topK);

  const selectedNames = rankedCats.map(c => c.category_group);
  const origCatList = data.heatmap.categories || [];
  const tierNamesShort = (data.heatmap.tiers || []).map(t => t.split(' (')[0]);

  // Ánh xạ lại chỉ số cột X (0 .. selectedNames.length - 1)
  const hmCells = [];
  selectedNames.forEach((catName, newXIdx) => {
    const oldCatIdx = origCatList.indexOf(catName);
    if (oldCatIdx === -1) return;
    (data.heatmap.data || []).forEach(item => {
      // item format từ backend: [t_idx, c_idx, neg_rate, count]
      if (item[1] === oldCatIdx) {
        hmCells.push([newXIdx, item[0], item[2], item[3]]);
      }
    });
  });

  const maxVal = Math.max(14, ...hmCells.map(c => c[2] || 0));

  chartHeatmap.setOption({
    tooltip: {
      position: 'top',
      formatter: p => {
        const catObj = rankedCats[p.data[0]] || {};
        const fullCat = catObj.category_group || '';
        const fullTier = (data.heatmap.tiers || [])[p.data[1]] || '';
        const cnt = p.data[3] ? `` : '';
        const meta = catObj.total_products
          ? `<br/><span style="color:#94a3b8;font-size:11px">Quy mô ngành: ${catObj.total_products} SP • ${Number(catObj.total_reviews).toLocaleString('en-US')} đánh giá</span>`
          : '';
        return `<b>${fullCat}</b><br/>${fullTier}: <b style="color:#e11d48">${p.data[2]}% phàn nàn</b>${cnt}${meta}`;
      }
    },
    xAxis: {
      data: selectedNames.map(shortCategoryName),
      axisLabel: { color: '#475569', fontSize: 11, fontWeight: 600, margin: 10, interval: 0 }
    },
    yAxis: {
      data: tierNamesShort,
      axisLabel: { color: '#475569', fontSize: 11, fontWeight: 500, margin: 10 }
    },
    visualMap: {
      min: 0,
      max: Math.ceil(maxVal),
      text: [`${Math.ceil(maxVal)}%`, '0%']
    },
    series: [{
      data: hmCells,
      label: {
        show: true,
        formatter: p => p.data[2] > 0 ? p.data[2] + '%' : '—',
        color: '#1e293b',
        fontWeight: 600,
        fontSize: 12
      }
    }]
  });
}

// Helper: Chỉ hiển thị icon sao (ví dụ: 4 -> ★★★★☆, 5 -> ★★★★★)

function updateDashboardWithRealData(data) {
  if (!data || !data.kpis) return;
  const k = data.kpis;

  // 1. Update 6 KPI cards
  const elTotal = document.getElementById('kpi-total');
  if (elTotal) elTotal.innerText = k.total_reviews.toLocaleString('en-US');

  const elRating = document.getElementById('kpi-rating');
  if (elRating) elRating.innerText = k.avg_rating.toFixed(2);

  const elRatingSub = document.getElementById('kpi-rating-sub');
  if (elRatingSub) elRatingSub.innerText = `Trên ${k.total_products.toLocaleString('en-US')} sản phẩm`;

  const elPos = document.getElementById('kpi-pos');
  if (elPos) elPos.innerText = k.positive_text_pct + '%';

  const elNeu = document.getElementById('kpi-neu');
  if (elNeu) elNeu.innerText = k.neutral_text_pct + '%';

  const elNeg = document.getElementById('kpi-neg');
  if (elNeg) elNeg.innerText = k.negative_text_pct + '%';

  const elConflict = document.getElementById('kpi-conflict');
  if (elConflict) elConflict.innerText = k.conflict_count.toLocaleString('en-US');

  // Update Donut legend rows
  const dPos = document.getElementById('donut-pos-text');
  if (dPos) dPos.innerText = `${k.positive_text_pct}% (${k.positive_text.toLocaleString('en-US')})`;
  const dNeu = document.getElementById('donut-neu-text');
  if (dNeu) dNeu.innerText = `${k.neutral_text_pct}% (${k.neutral_text.toLocaleString('en-US')})`;
  const dNeg = document.getElementById('donut-neg-text');
  if (dNeg) dNeg.innerText = `${k.negative_text_pct}% (${k.negative_text.toLocaleString('en-US')})`;

  // 2. Time Series Chart
  const chartTs = getOrInitChart('chart-timeseries');
  if (chartTs && data.time_series && data.time_series.length > 0) {
    const recentTs = data.time_series.slice(-18);
    chartTs.setOption({
      xAxis: { data: recentTs.map(d => d.year_month) },
      series: [
        { data: recentTs.map(d => d.total_reviews) },
        { data: recentTs.map(d => d.negative_pct) }
      ]
    });
  }

  // 3. Donut Chart (with center metric information)
  const chartDonut = getOrInitChart('chart-donut');
  if (chartDonut) {
    chartDonut.setOption({
      title: {
        text: k.positive_text_pct + '%',
        subtext: `${k.usable_text_reviews.toLocaleString('en-US')} nhận xét`,
        left: 'center',
        top: '36%',
        itemGap: 4,
        textStyle: {
          fontSize: 22,
          fontWeight: '800',
          color: '#10b981',
          fontFamily: 'JetBrains Mono, monospace'
        },
        subtextStyle: {
          fontSize: 11,
          fontWeight: '600',
          color: '#64748b',
          fontFamily: 'Plus Jakarta Sans, sans-serif'
        }
      },
      series: [{
        data: [
          { value: k.positive_text, name: 'Tích cực', itemStyle: { color: '#10b981' } },
          { value: k.neutral_text, name: 'Trung lập', itemStyle: { color: '#f59e0b' } },
          { value: k.negative_text, name: 'Tiêu cực', itemStyle: { color: '#f43f5e' } }
        ]
      }]
    });
  }

  // 4. Price Tier Chart (Tab 1) & Tier Detail Chart (Tab 2)
  if (data.price_tiers && data.price_tiers.length > 0) {
    const chartTier = getOrInitChart('chart-tier');
    if (chartTier) {
      chartTier.setOption({
        xAxis: { data: data.price_tiers.map(t => t.price_tier) },
        series: [{ data: data.price_tiers.map(t => t.text_negative_pct) }]
      });
    }

    const chartTierDetail = getOrInitChart('chart-tier-detail');
    if (chartTierDetail) {
      chartTierDetail.setOption({
        xAxis: { data: data.price_tiers.map(t => t.price_tier.split(' (')[0]) },
        series: [
          { name: '% Hài lòng', data: data.price_tiers.map(t => t.text_positive_pct) },
          { name: '% Phàn nàn', data: data.price_tiers.map(t => t.text_negative_pct) }
        ]
      });
    }
  }

  // 4b. Heatmap Chart (Tab 2 — mặc định lọc Top 3 danh mục nhiều SP & nhiều bình luận nhất)
  renderHeatmapFromCache(data);

  // 5. Category Chart (Tab 1) & Category Table (Tab 2)
  if (data.categories && data.categories.length > 0) {
    const chartCat = getOrInitChart('chart-category');
    if (chartCat) {
      const catsRev = data.categories.slice(0, 6).reverse();
      chartCat.setOption({
        grid: { top: 15, right: 48, bottom: 25, left: 12, containLabel: true },
        yAxis: {
          data: catsRev.map(c =>
            c.category_group
              .replace('Văn Phòng Phẩm', 'VPP')
              .replace('Máy Tính Bảng', 'MTB')
          ),
          axisLabel: { color: '#475569', fontSize: 11, fontWeight: 500, margin: 10 }
        },
        series: [{
          data: catsRev.map(c => c.text_positive_pct),
          label: { show: true, position: 'right', formatter: '{c}%', color: '#64748b', fontSize: 11, fontWeight: 600 }
        }]
      });
    }

    const catTbody = document.getElementById('table-category-body');
    if (catTbody) {
      catTbody.innerHTML = data.categories.map(c => `
        <tr class="hover:bg-rose-50/40">
          <td class="py-3 px-4 font-semibold text-slate-800">${c.category_group}</td>
          <td class="py-3 px-4 text-right">${c.total_products}</td>
          <td class="py-3 px-4 text-right font-mono">${c.total_reviews.toLocaleString('en-US')}</td>
          <td class="py-3 px-4 text-right font-mono font-bold text-amber-500">${c.avg_rating.toFixed(2)} ★</td>
          <td class="py-3 px-4 text-right font-mono font-bold text-emerald-600">${c.text_positive_pct.toFixed(1)}%</td>
          <td class="py-3 px-4 text-right font-mono font-bold text-rose-500">${c.text_negative_pct.toFixed(1)}%</td>
          <td class="py-3 px-4 text-right font-mono text-rose-600">${c.high_star_negative_count.toLocaleString('en-US')} ca</td>
        </tr>
      `).join('');
    }
  }

  // 6. Customer Tab Charts & Conflict Reviews Table (Only Star Icons)
  if (data.customer_segments) {
    const cp = getOrInitChart('chart-customer-photo');
    if (cp && data.customer_segments.photo && data.customer_segments.photo.length > 0) {
      cp.setOption({
        xAxis: { data: data.customer_segments.photo.map(r => r.segment_value.split(' (')[0]) },
        series: [{ data: data.customer_segments.photo.map(r => r.text_negative_pct) }]
      });
    }

    const cf = getOrInitChart('chart-customer-freq');
    if (cf && data.customer_segments.frequency && data.customer_segments.frequency.length > 0) {
      cf.setOption({
        xAxis: { data: data.customer_segments.frequency.map(r => r.segment_value.split(' (')[0]) },
        series: [{ data: data.customer_segments.frequency.map(r => r.text_positive_pct) }]
      });
    }

    const cs = getOrInitChart('chart-customer-seller');
    if (cs && data.customer_segments.sellers && data.customer_segments.sellers.length > 0) {
      const topSellers = data.customer_segments.sellers.slice(0, 5).reverse();
      cs.setOption({
        tooltip: {
          trigger: 'axis',
          formatter: params => {
            const p = params[0];
            const rawSeller = topSellers[p.dataIndex];
            return `<b>${rawSeller.segment_value}</b><br/>% Hài lòng: <b>${p.value}%</b> (${Number(rawSeller.total_reviews).toLocaleString('en-US')} đánh giá)`;
          }
        },
        grid: { top: 15, right: 48, bottom: 25, left: 12, containLabel: true },
        xAxis: {
          type: 'value',
          max: 100,
          axisLabel: { formatter: '{value}%', color: '#94a3b8', fontSize: 10 },
          splitLine: { lineStyle: { color: '#f1f5f9' } }
        },
        yAxis: {
          type: 'category',
          data: topSellers.map(r => formatSellerName(r.segment_value)),
          axisLabel: { color: '#475569', fontSize: 11, fontWeight: 500, margin: 10 }
        },
        series: [{
          name: '% Hài lòng',
          type: 'bar',
          barWidth: '48%',
          itemStyle: { color: '#fb7185', borderRadius: [0, 6, 6, 0] },
          label: { show: true, position: 'right', formatter: '{c}%', color: '#64748b', fontSize: 11, fontWeight: 600 },
          data: topSellers.map(r => r.text_positive_pct)
        }]
      });
    }
  }

  if (data.conflict_samples && data.conflict_samples.length > 0) {
    const cBody = document.getElementById('table-conflicts-body');
    if (cBody) {
      cBody.innerHTML = data.conflict_samples.slice(0, 12).map(r => {
        const starsStr = renderStarsOnly(r.rating);
        return `
          <tr class="hover:bg-rose-50/30">
            <td class="py-3 px-4 font-semibold text-slate-800 max-w-[260px] truncate" title="${r.product_name}">${r.product_name}</td>
            <td class="py-3 px-4 text-center font-bold text-amber-500 tracking-wider whitespace-nowrap">${starsStr}</td>
            <td class="py-3 px-4 text-center whitespace-nowrap"><span class="px-2.5 py-1 rounded-full text-[11px] font-semibold bg-rose-100 text-rose-700">Thất vọng / Tiêu cực</span></td>
            <td class="py-3 px-4 text-slate-600 font-medium">"${r.content_clean}"</td>
          </tr>
        `;
      }).join('');
    }
  }
}

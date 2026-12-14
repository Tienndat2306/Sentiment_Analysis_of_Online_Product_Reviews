/**
 * Initial ECharts setup, responsive resize handler & startup data bootstrap
 */

// ECharts Initialization
window.addEventListener('DOMContentLoaded', () => {
  // 1. Time Series Chart
  const chartTsElem = document.getElementById('chart-timeseries');
  if (chartTsElem) {
    const chartTs = echarts.init(chartTsElem);
    const months = ['T1', 'T2', 'T3', 'T4', 'T5', 'T6', 'T7', 'T8', 'T9', 'T10', 'T11', 'T12'];
    chartTs.setOption({
      tooltip: { trigger: 'axis' },
      grid: { top: 30, right: 30, bottom: 25, left: 45 },
      xAxis: {
        type: 'category',
        data: months,
        axisLine: { lineStyle: { color: '#e2e8f0' } },
        axisLabel: { color: '#64748b' }
      },
      yAxis: [
        {
          type: 'value',
          name: 'Đánh giá',
          nameTextStyle: { color: '#94a3b8', fontSize: 11 },
          splitLine: { lineStyle: { color: '#f8fafc', type: 'dashed' } },
          axisLabel: { color: '#94a3b8' }
        },
        {
          type: 'value',
          name: '% Tiêu cực',
          nameTextStyle: { color: '#f43f5e', fontSize: 11 },
          axisLabel: { formatter: '{value}%', color: '#f43f5e' },
          splitLine: { show: false }
        }
      ],
      series: [
        {
          name: 'Số đánh giá',
          type: 'bar',
          barWidth: '38%',
          itemStyle: {
            color: new echarts.graphic.LinearGradient(0, 0, 0, 1, [
              { offset: 0, color: '#fecdd3' },
              { offset: 1, color: '#ffe4e6' }
            ]),
            borderRadius: [6, 6, 0, 0]
          },
          data: [2800, 3100, 3900, 4200, 4500, 4100, 3800, 4600, 5100, 4900, 5400, 6200]
        },
        {
          name: '% Tiêu cực',
          type: 'line',
          yAxisIndex: 1,
          smooth: true,
          symbolSize: 6,
          lineStyle: { color: '#f43f5e', width: 3 },
          itemStyle: { color: '#f43f5e' },
          data: [8.5, 8.2, 7.6, 7.9, 7.1, 7.4, 6.9, 7.2, 8.1, 7.3, 7.5, 6.8]
        }
      ]
    });
  }

  // 2. Donut Chart (bổ sung thông tin trung tâm để không bị rỗng)
  const chartDonutElem = document.getElementById('chart-donut');
  if (chartDonutElem) {
    const chartDonut = echarts.init(chartDonutElem);
    chartDonut.setOption({
      tooltip: { trigger: 'item', formatter: '{b}: {c} ({d}%)' },
      legend: { show: false },
      title: {
        text: '82.4%',
        subtext: 'Tích cực',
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
      series: [
        {
          name: 'Cảm xúc',
          type: 'pie',
          radius: ['58%', '82%'],
          avoidLabelOverlap: false,
          itemStyle: {
            borderRadius: 8,
            borderColor: '#ffffff',
            borderWidth: 3
          },
          label: { show: false },
          data: [
            { value: 82.4, name: 'Tích cực', itemStyle: { color: '#10b981' } },
            { value: 9.8, name: 'Trung lập', itemStyle: { color: '#f59e0b' } },
            { value: 7.8, name: 'Tiêu cực', itemStyle: { color: '#f43f5e' } }
          ]
        }
      ]
    });
  }

  // 3. Price Tier Chart
  const chartTierElem = document.getElementById('chart-tier');
  if (chartTierElem) {
    const chartTier = echarts.init(chartTierElem);
    chartTier.setOption({
      tooltip: { trigger: 'axis' },
      grid: { top: 20, right: 20, bottom: 25, left: 45 },
      xAxis: {
        type: 'category',
        data: ['Bình dân (<200k)', 'Tầm trung (200k-1.5M)', 'Cao cấp (>1.5M)'],
        axisLabel: { color: '#64748b' }
      },
      yAxis: {
        type: 'value',
        axisLabel: { formatter: '{value}%', color: '#94a3b8' },
        splitLine: { lineStyle: { color: '#f1f5f9' } }
      },
      series: [{
        name: '% Tiêu cực',
        type: 'bar',
        barWidth: '40%',
        itemStyle: {
          color: function(params) {
            const colors = ['#38bdf8', '#f59e0b', '#f43f5e'];
            return colors[params.dataIndex] || '#f43f5e';
          },
          borderRadius: [8, 8, 0, 0]
        },
        data: [5.2, 7.8, 11.4]
      }]
    });
  }

  // 4. Category Chart (sử dụng containLabel: true để không bị cắt/đè chữ danh mục)
  const chartCatElem = document.getElementById('chart-category');
  if (chartCatElem) {
    const chartCat = echarts.init(chartCatElem);
    chartCat.setOption({
      tooltip: { trigger: 'axis' },
      grid: { top: 15, right: 48, bottom: 25, left: 12, containLabel: true },
      xAxis: {
        type: 'value',
        max: 100,
        axisLabel: { formatter: '{value}%', color: '#94a3b8' },
        splitLine: { lineStyle: { color: '#f1f5f9' } }
      },
      yAxis: {
        type: 'category',
        data: ['Đồ Chơi - Mẹ & Bé', 'Điện & Đồ Gia Dụng', 'Làm Đẹp - Sức Khỏe', 'Điện Thoại - MTB', 'Sách & VPP'],
        axisLabel: { color: '#475569', fontSize: 11, fontWeight: 500, margin: 10 }
      },
      series: [{
        name: '% Hài lòng',
        type: 'bar',
        barWidth: '50%',
        itemStyle: { color: '#fb7185', borderRadius: [0, 8, 8, 0] },
        label: { show: true, position: 'right', formatter: '{c}%', color: '#64748b', fontSize: 11, fontWeight: 600 },
        data: [81.5, 79.8, 84.1, 76.5, 89.2]
      }]
    });
  }

  // 5. Tier Detail Chart
  const chartTierDetailElem = document.getElementById('chart-tier-detail');
  if (chartTierDetailElem) {
    const chartTierDetail = echarts.init(chartTierDetailElem);
    chartTierDetail.setOption({
      tooltip: { trigger: 'axis' },
      legend: { data: ['% Hài lòng', '% Phàn nàn'], top: 0 },
      grid: { top: 35, right: 20, bottom: 25, left: 45 },
      xAxis: {
        type: 'category',
        data: ['Bình dân', 'Tầm trung', 'Cao cấp'],
        axisLabel: { color: '#64748b' }
      },
      yAxis: {
        type: 'value',
        axisLabel: { formatter: '{value}%', color: '#94a3b8' },
        splitLine: { lineStyle: { color: '#f1f5f9' } }
      },
      series: [
        {
          name: '% Hài lòng',
          type: 'bar',
          itemStyle: { color: '#10b981', borderRadius: [6, 6, 0, 0] },
          data: [86.5, 81.2, 74.8]
        },
        {
          name: '% Phàn nàn',
          type: 'bar',
          itemStyle: { color: '#f43f5e', borderRadius: [6, 6, 0, 0] },
          data: [5.2, 7.8, 11.4]
        }
      ]
    });
  }

  // 6. Heatmap Chart (Mặc định Top 3 danh mục nhiều SP & bình luận nhất — ma trận 3x3 thoáng đẹp)
  const chartHeatmapElem = document.getElementById('chart-heatmap');
  if (chartHeatmapElem) {
    const chartHeatmap = echarts.init(chartHeatmapElem);
    const categories = ['Sách & VPP', 'Điện & Gia Dụng', 'Bách Hóa'];
    const tiers = ['Bình dân', 'Tầm trung', 'Cao cấp'];
    const data = [
      [0, 0, 5.8], [0, 1, 9.2], [0, 2, 11.4],
      [1, 0, 8.9], [1, 1, 13.5], [1, 2, 16.2],
      [2, 0, 7.6], [2, 1, 11.8], [2, 2, 14.1]
    ];
    chartHeatmap.setOption({
      tooltip: { position: 'top', formatter: p => `${categories[p.data[0]]} (${tiers[p.data[1]]}): ${p.data[2]}% tiêu cực` },
      grid: { top: 12, right: 20, bottom: 72, left: 15, containLabel: true },
      xAxis: { type: 'category', data: categories, axisLabel: { color: '#475569', fontSize: 11, fontWeight: 600, margin: 10 } },
      yAxis: { type: 'category', data: tiers, axisLabel: { color: '#475569', fontSize: 11, fontWeight: 500, margin: 10 } },
      visualMap: {
        min: 0,
        max: 17,
        calculable: true,
        orient: 'horizontal',
        left: 'center',
        bottom: 2,
        itemWidth: 12,
        itemHeight: 120,
        text: ['17%', '0%'],
        textStyle: { color: '#64748b', fontSize: 11 },
        inRange: { color: ['#ffe4e6', '#fb7185', '#be123c'] }
      },
      series: [{
        name: '% Tiêu cực',
        type: 'heatmap',
        data: data,
        label: {
          show: true,
          formatter: p => p.data[2] + '%',
          color: '#1e293b',
          fontWeight: 600,
          fontSize: 12
        },
        emphasis: { itemStyle: { shadowBlur: 10, shadowColor: 'rgba(0, 0, 0, 0.2)' } }
      }]
    });
  }

  // Customer sub charts
  const chartPhotoElem = document.getElementById('chart-customer-photo');
  if (chartPhotoElem) {
    const cp = echarts.init(chartPhotoElem);
    cp.setOption({
      tooltip: { trigger: 'axis' },
      grid: { top: 15, right: 20, bottom: 25, left: 15, containLabel: true },
      xAxis: { type: 'category', data: ['Không ảnh', 'Có gửi ảnh'], axisLabel: { color: '#475569', fontSize: 11, fontWeight: 500 } },
      yAxis: { type: 'value', axisLabel: { formatter: '{value}%', color: '#94a3b8' }, splitLine: { lineStyle: { color: '#f1f5f9' } } },
      series: [{
        type: 'bar',
        barWidth: '40%',
        itemStyle: { color: '#f43f5e', borderRadius: [6, 6, 0, 0] },
        data: [6.1, 12.8]
      }]
    });
  }

  const chartFreqElem = document.getElementById('chart-customer-freq');
  if (chartFreqElem) {
    const cf = echarts.init(chartFreqElem);
    cf.setOption({
      tooltip: { trigger: 'axis' },
      grid: { top: 15, right: 20, bottom: 25, left: 15, containLabel: true },
      xAxis: { type: 'category', data: ['Mua lần đầu', 'Mua 2-4 lần', 'Khách VIP'], axisLabel: { color: '#475569', fontSize: 11, fontWeight: 500 } },
      yAxis: { type: 'value', axisLabel: { formatter: '{value}%', color: '#94a3b8' }, splitLine: { lineStyle: { color: '#f1f5f9' } } },
      series: [{
        type: 'bar',
        barWidth: '40%',
        itemStyle: { color: '#10b981', borderRadius: [6, 6, 0, 0] },
        data: [79.2, 85.6, 91.4]
      }]
    });
  }

  const chartSellerElem = document.getElementById('chart-customer-seller');
  if (chartSellerElem) {
    const cs = echarts.init(chartSellerElem);
    cs.setOption({
      tooltip: { trigger: 'axis' },
      grid: { top: 15, right: 48, bottom: 25, left: 12, containLabel: true },
      xAxis: {
        type: 'value',
        max: 100,
        axisLabel: { formatter: '{value}%', color: '#94a3b8', fontSize: 10 },
        splitLine: { lineStyle: { color: '#f1f5f9' } }
      },
      yAxis: {
        type: 'category',
        data: ['Pmart', 'Nhà sách Fahasa', 'Thành Thuận Thiên', 'Durex Official', 'Tiki Trading'],
        axisLabel: { color: '#475569', fontSize: 11, fontWeight: 500, margin: 10 }
      },
      series: [{
        name: '% Hài lòng',
        type: 'bar',
        barWidth: '48%',
        itemStyle: { color: '#fb7185', borderRadius: [0, 6, 6, 0] },
        label: { show: true, position: 'right', formatter: '{c}%', color: '#64748b', fontSize: 11, fontWeight: 600 },
        data: [79.7, 91.8, 80.6, 76.1, 80.9]
      }]
    });
  }

  // Models comparison
  const chartModelsElem = document.getElementById('chart-models');
  if (chartModelsElem) {
    const cm = echarts.init(chartModelsElem);
    cm.setOption({
      tooltip: { trigger: 'axis' },
      grid: { top: 20, right: 20, bottom: 25, left: 40 },
      xAxis: { type: 'category', data: ['PhoBERT', 'LinearSVC', 'LogReg', 'NaiveBayes'], axisLabel: { color: '#64748b' } },
      yAxis: { type: 'value', min: 80, max: 96, axisLabel: { formatter: '{value}%', color: '#94a3b8' } },
      series: [{
        type: 'bar',
        barWidth: '40%',
        itemStyle: { color: '#f43f5e', borderRadius: [6, 6, 0, 0] },
        data: [94.2, 92.3, 89.1, 84.5]
      }]
    });
  }

  // 7. Confusion Matrix (đồng bộ dải màu visualMap giống Bản đồ nhiệt tỷ lệ không hài lòng)
  const chartCmElem = document.getElementById('chart-cm');
  if (chartCmElem) {
    const cme = echarts.init(chartCmElem);
    const cmLabels = ['Tích cực', 'Trung lập', 'Tiêu cực'];
    cme.setOption({
      tooltip: {
        position: 'top',
        formatter: p => `Thực tế <b>${cmLabels[p.data[1]]}</b> → Dự đoán <b>${cmLabels[p.data[0]]}</b>: ${p.data[2]}%`
      },
      grid: { top: 12, right: 20, bottom: 72, left: 15, containLabel: true },
      xAxis: { type: 'category', data: cmLabels, axisLabel: { color: '#475569', fontWeight: 500, margin: 10 } },
      yAxis: { type: 'category', data: cmLabels, axisLabel: { color: '#475569', fontWeight: 500, margin: 10 } },
      visualMap: {
        min: 0,
        max: 100,
        calculable: true,
        orient: 'horizontal',
        left: 'center',
        bottom: 2,
        itemWidth: 12,
        itemHeight: 120,
        text: ['100%', '0%'],
        textStyle: { color: '#64748b', fontSize: 11 },
        inRange: { color: ['#ffe4e6', '#fb7185', '#be123c'] }
      },
      series: [{
        name: 'Độ chính xác',
        type: 'heatmap',
        data: [
          [0, 0, 94], [0, 1, 4], [0, 2, 2],
          [1, 0, 8], [1, 1, 78], [1, 2, 14],
          [2, 0, 3], [2, 1, 8], [2, 2, 89]
        ],
        label: {
          show: true,
          formatter: p => p.data[2] + '%',
          color: '#1e293b',
          fontWeight: 600
        },
        emphasis: { itemStyle: { shadowBlur: 10, shadowColor: 'rgba(0, 0, 0, 0.2)' } }
      }]
    });
  }

  window.addEventListener('resize', () => {
    [
      chartTsElem, chartDonutElem, chartTierElem, chartCatElem,
      chartTierDetailElem, chartHeatmapElem, chartPhotoElem,
      chartFreqElem, chartSellerElem, chartModelsElem, chartCmElem,
      document.getElementById('chart-product-drift-timeline'),
      document.getElementById('chart-transition-matrix')
    ].forEach(el => {
      if (el) {
        const inst = echarts.getInstanceByDom(el);
        if (inst) inst.resize();
      }
    });
  });

  // Load real data from backend if server is running
  applyFilters();
});

// Aggregate reports from the pinned dataset. Viewing a result never calls an LLM.
function renderResearch({data,state,key,icon,escape,int,numeric}){
  const reports=data.research||{}, id=state.study||'c1', selected=reports[id];
  const labels={c1:'Giá liên sàn',c2:'Đối soát D+1',c3:'Xếp hạng nguyên nhân'};
  const val=(v,p=0)=>v==null?'—':numeric(v,p);
  const pct=(v,p=2)=>v==null?'—':numeric(v*100,p)+'%';
  const day=s=>s.slice(8,10)+'/'+s.slice(5,7);
  const nav=`<div class="rq-choices">${Object.entries(labels).map(([k,v])=>{
    const d=reports[k];
    const meta=!d?'Chưa có kết quả':k==='c1'?int(d.days)+' ngày · '+int(d.paired_minutes)+' cặp giá':
        k==='c2'?int(d.verified_days)+' ngày · Binance BTCUSDT':int(d.n_scenarios)+' ca · '+int(d.rows.length)+' phương pháp';
    return `<button data-study="${k}" class="panel rq-choice${key(id,k)}" aria-pressed="${id===k}">
      <span>${k.toUpperCase()}</span><div><strong>${v}</strong><small>${meta}</small></div></button>`;
  }).join('')}</div>`;
  const section=(title,subtitle,content,foot='')=>`<section class="panel"><div class="tabletop">
    <h2>${title}</h2><p class="explain">${subtitle}</p></div>${content}${foot?`<div class="note">${foot}</div>`:''}</section>`;
  const lead=(question,answer,tag)=>`<section class="panel rq-lead"><div><small>${tag}</small>
    <h2>${question}</h2><p>${answer}</p></div><button class="action" data-act="report">${icon('download')}Tải JSON</button></section>`;
  const table=(head,rows)=>`<div class="tabular"><table><thead><tr>${head.map(h=>`<th>${h}</th>`).join('')}</tr></thead>
    <tbody>${rows.map(row=>`<tr>${row.map(c=>`<td>${c}</td>`).join('')}</tr>`).join('')}</tbody></table></div>`;
  const columns=(points,field,color,unit)=> {
    const peak=Math.max(...points.map(p=>p[field]),1);
    return `<div class="rq-columns">${points.map(p=>`<div class="rq-column" title="${escape(p.day)} · ${int(p[field])} ${unit}">
      <b>${p[field]>=1e6?val(p[field]/1e6,2)+' tr':p[field]>=1e4?val(p[field]/1e3,1)+' k':int(p[field])}</b><div style="height:${p[field] ? Math.max(1,100*p[field]/peak) : 0}px;background:${color}"></div><small>${escape(day(p.day))}</small></div>`).join('')}</div>`;
  };
  const bars=(items,limit)=>`<div class="rq-bars">${items.map(([label,n,detail,color])=>`<div class="rq-bar">
    <span>${label}</span><div><div style="width:${100*n/limit}%;background:${color}"></div></div><b>${detail}</b></div>`).join('')}</div>`;

  function c1(d){
    const a=d.aligned,t=d.controlled;
    const sensitivity=d.market_sensitivity?.length?section('Khi thay đổi ngưỡng chọn mẫu',
      'Cố định hai bộ phát hiện. Thay ngưỡng lợi suất của nhóm tài sản tham chiếu để chọn các thời điểm biến động.',
      table(['Ngưỡng','Thời điểm','Ngày','Cặp tài sản–phút','Từng sàn','C1','Giảm cảnh báo'],
        d.market_sensitivity.map(r=>[(r.threshold_bps===80?'<b>80 bps · chính</b>':val(r.threshold_bps)+' bps'),
          val(r.instants),val(r.days),val(r.minutes),val(r.baseline),val(r.c1),pct(r.reduction)])),
      '100 điểm cơ bản (bps) bằng 1%. Các mẫu chồng lấn nên không cộng kết quả giữa các ngưỡng.'):'';
    const raw=section('Cảnh báo theo ngày','Binance và Coinbase · Giờ UTC',
      columns(d.by_day,'alerts','var(--accent)','cảnh báo'),
      `${int(d.alerts)} cảnh báo lịch sử, trong đó ${int(a.gap_or_first_alerts)} nằm ở phút đầu hoặc sau khoảng trống. Chưa có nhãn đúng sai.`);
    const market=section('Khi nhiều tài sản cùng biến động',
      `${int(a.market_minutes)} cặp tài sản–phút · Tín hiệu thị trường lấy từ các tài sản khác`,
      bars([['Từng sàn',a.market_baseline,val(a.market_baseline)+' cảnh báo','#7caaff'],['Liên sàn',a.market_c1,val(a.market_c1)+' cảnh báo','var(--up)']],a.market_minutes||1),
      `Trên toàn bộ ${int(a.minutes)} cặp tài sản–phút đủ điều kiện, số cảnh báo tương ứng là ${int(a.baseline)} và ${int(a.c1)}.`);
    return lead('Đối chiếu hai sàn có giảm cảnh báo khi thị trường cùng biến động?',
        `Ở ${int(a.market_timestamps.length)} thời điểm biến động chung (ngưỡng 80 bps), số cảnh báo giảm từ <b>${int(a.market_baseline)}</b> xuống <b>${int(a.market_c1)}</b>${a.market_baseline?`, giảm <b>${pct(1-a.market_c1/a.market_baseline)}</b>`:""}. Chưa có nhãn độc lập để đo tỷ lệ báo giả trên dữ liệu gốc.`,
        'C1 · QUAN SÁT LỊCH SỬ')+`<div class="rq-split">${raw}${market}</div>`+
      section('Thử nghiệm có đối chứng',`${int(t.windows)} cửa sổ giá thật · Mỗi cửa sổ ${int(t.window_minutes)} phút · Thay đổi giá đóng cửa phút cuối`,
        table(['Phương pháp','Cảnh báo gốc','Sốc chung · cảnh báo','Lỗi một sàn · phát hiện','Tỷ lệ phát hiện','Tỷ lệ chỉ đúng sàn'],
        [['Từng sàn',t.baseline],['Liên sàn C1',t.c1]].map(([name,m])=>[name,val(m.clean)+' / '+val(t.windows),
          val(m.market)+' / '+val(t.market_trials),val(m.fault)+' / '+val(t.fault_trials),'<b>'+pct(m.recall)+'</b>',pct(m.target_recall)])),
        'Cùng một cú sốc trên hai sàn mô phỏng biến động thị trường. Lỗi chỉ tác động một sàn mô phỏng dữ liệu sai. Các phép thử dùng lại cửa sổ giá.')+
      sensitivity+section('Phân bố cảnh báo theo tài sản','Tất cả cảnh báo C1 lịch sử',
        bars(Object.entries(d.by_symbol).sort((a,b)=>b[1]-a[1]).map(([sym,n])=>[escape(sym),n,int(n),'var(--accent)']),Math.max(1,...Object.values(d.by_symbol))));
  }
  function hours(days){
    if(!days.length||!days.every(r=>r.hourly_volume?.length===24))return '';
    const clock=h=>String(h).padStart(2,'0');
    const all=days.flatMap(r=>r.hourly_volume);
    const equal=all.filter(h=>h.volume_delta===0).length;
    const cells=days.map(r=>`<strong>${escape(day(r.date))}</strong>${r.hourly_volume.map(h=>{
      const delta=h.volume_delta;
      const ratio=delta/Math.max(1,h.official_count);
      const band=delta===0?'equal':delta<0?'over':ratio<.1?'low':ratio<.5?'mid':'high';
      const detail=day(r.date)+' · '+clock(h.hour_utc)+':00 UTC · Binance '+int(h.official_count)+' · Bronze '+int(h.stream_count)+' · '+(delta>=0?'Thiếu ':'Dư ')+int(Math.abs(delta));
      return `<button type="button" class="${band}" data-hour="${escape(detail)}" title="${escape(detail)}" aria-label="${escape(detail)}" aria-pressed="false"></button>`;
    }).join('')}`).join('');
    return section('Độ phủ theo giờ UTC',int(equal)+'/'+int(all.length)+' giờ có số giao dịch bằng nhau. Chọn một ô để xem chi tiết.',
      `<div class="rq-heat"><div><span></span>${Array.from({length:24},(_,i)=>'<span>'+clock(i)+'</span>').join('')}${cells}</div></div>
       <div class="rq-scale"><span class="equal">Bằng nhau</span><span class="low">Thiếu dưới 10%</span>
       <span class="mid">10% đến dưới 50%</span><span class="high">Từ 50%</span>${all.some(h=>h.volume_delta<0)?'<span class="over">Dư</span>':''}</div>
       <div class="note" role="status" data-hour-detail>Chênh lệch số lượng theo giờ. Bảng từng ngày bên dưới đối chiếu cả ID và giá trị.</div>`);
  }
  function c2(d){
    const t=d.totals,p=d.pilot;
    const days=d.days.filter(r=>r.official_count>0);
    if(!days.length)return section('Chưa có ngày đối soát đủ điều kiện',escape(d.note),'');
    return lead('Luồng thu thập thiếu bao nhiêu giao dịch so với Binance?',
      `Đối soát <b>${val(t.official_count)}</b> ID chính thức, phát hiện <b>${val(t.missing)}</b> ID thiếu và <b>${val(t.mismatch)}</b> giao dịch khớp ID nhưng lệch giá trị. Tỷ lệ khớp đầy đủ là <b>${pct(t.match_ratio)}</b>.`,
      `C2 · BTCUSDT · ${int(d.verified_days)}/${int(d.planned_days)} NGÀY ĐÃ ĐỐI SOÁT`)+
      `<div class="rq-split">${section('ID thiếu theo ngày','BTCUSDT · k = nghìn, tr = triệu · Rê chuột để xem số ID chính xác',
        columns(days.map(r=>({...r,day:r.date})),'missing','#f0b76a','ID thiếu'),
        'Tệp đối chứng được xác minh bằng SHA-256. Ranh giới ngày theo thời gian giao dịch UTC.')}
        ${section('Đối chiếu theo mã giao dịch','Đơn vị · giao dịch BTCUSDT',
        table(['Chỉ tiêu','Số lượng'],[['Khớp đầy đủ',val(t.matched)],['Chỉ có ở luồng thu',val(t.extra)],['Sai giá',val(t.price_mismatch)],['Sai khối lượng',val(t.qty_mismatch)],['Lệch trên 1 giây',val(t.time_mismatch)]]))}</div>`+
      (p?.official_count?section('Liên hệ ca BTC-GAP · 05/12/2026','11:00–12:00 UTC · Tập con của kết quả theo ngày',
        table(['Binance D+1','Luồng thu','ID thiếu','Sai giá trị'],[[val(p.official_count),val(p.stream_count),val(p.missing),val(p.mismatch)]]),
        `Trong ${p.missing_minutes_utc.length} phút Bronze trống (${escape(p.missing_minutes_utc.join(', '))} UTC), Binance ghi nhận ${val(p.trades_in_missing_minutes)} giao dịch. ${p.missing?`Còn ${val(p.missing-p.trades_in_missing_minutes)} ID thiếu (${pct(1-p.trades_in_missing_minutes/p.missing)}) trong các phút vẫn có giao dịch.`:""} Chưa xác định nguyên nhân mất dữ liệu.`):'')+
      hours(days)+section('Độ phủ từng ngày','Cùng cặp BTCUSDT và cửa sổ UTC',
        table(['Ngày UTC','Phút có lệnh','Binance D+1','Luồng thu','Khớp đầy đủ','ID thiếu','ID thừa','Sai giá trị','Tỷ lệ khớp'],
          d.days.map(r=>[escape(r.date),val(r.active_minutes),val(r.official_count),val(r.stream_count),val(r.matched),val(r.missing),val(r.extra),val(r.mismatch),
            r.official_count?pct(r.matched/r.official_count,3):'Chưa đo'])),escape(d.note))+
      section('Khoảng hở ID trong ngày', 'Đếm hồi cứu theo ID nhỏ nhất và lớn nhất quan sát được. Có thể bỏ sót khi thiếu dữ liệu ở hai đầu ngày.',
        table(['Tổng ID thiếu','Trong khoảng quan sát','Ngoài khoảng quan sát','Độ phủ khoảng hở'],
          [[val(t.missing),val(t.detected_missing),val(t.missing-t.detected_missing),pct(t.detection_coverage)]]),
        'Tệp Binance được kiểm tra độc lập từng ngày. So sánh chính xác giá, lượng và áp dụng dung sai 1 giây cho thời điểm khớp lệnh.');
  }
  function c3(d){
    const names={heuristic:'Heuristic',baro:'BARO',rcd:'RCD',hybrid:'Hybrid',agent:'Groq Agent'};
    const agent=d.rows.find(r=>r.method==='agent');
    const labels={FT02:'Mất giao dịch',FT03:'Trùng giao dịch',FT06:'Lệch đồng hồ',FT10:'Lệch giá liên sàn'};
    const order=d.order_check;
    const detected=new Set(d.cases.filter(c=>c.detector_hit).map(c=>c.id));
    const gated=order?.trials?.reduce((n,t)=>n+(detected.has(t.id)?t.ac1:0),0);
    const first=d.cases.filter(c=>c.rows.find(m=>m.method==='agent')?.top1?.[0]==='finobs:raw.binance.trade').length;
    const sensitivity=order?.n?section('Khi đảo thứ tự hai sàn', 'Giữ nguyên dữ liệu, câu lệnh và mô hình. Mỗi lượt chỉ đổi thứ tự nguồn trong dữ liệu đưa cho Groq.',
      table(['Nguồn đứng trước','Số ca','Xếp đúng','Chọn Binance','AC@1','Vừa phát hiện vừa xếp đúng'],[
        ['Binance',val(agent.n),val(agent.correct),val(first),pct(agent.ac1),pct(agent.detection_gated_ac1)],
        ['Coinbase',val(order.n),val(order.correct),val(order.binance_picks),pct(order.ac1),order.n===d.n_scenarios?pct(gated/order.n):'—']
      ]), 'Mô hình đổi dự đoán ở '+val(order.changed)+' trong '+val(order.paired)+' ca ghép cặp. Hai lượt dùng lại cùng sự cố nên không gộp thành mẫu lớn hơn.'):'';
    const compare=bars(d.rows.map(r=>[names[r.method],r.ac1||0,pct(r.ac1,1),
      r.method==='agent'?'var(--up)':'var(--accent)']),1);
    const score=row=>row?.ac1==null?'—':`<span class="rq-hit ${row.ac1===1?'positive':row.ac1===0?'negative':''}">${val(row.ac1,2)}</span>`;
    return lead('Phương pháp nào xác định đúng nguồn gây lỗi?',
      `${agent?.n?`Agent đạt <b>${pct(agent.ac1,1)}</b> AC@1 trên ${int(agent.n)} ca. Khi cần cả cảnh báo đúng và xếp đúng nguồn, Agent đạt <b>${pct(agent.detection_gated_ac1,1)}</b>.`:'Chưa có kết quả Groq.'} Bộ phát hiện báo đúng tín hiệu trong <b>${int(detected.size)}/${int(d.n_scenarios)}</b> ca. Tất cả phương pháp đều biết trước khoảng thời gian cần điều tra.`,
      'C3 · TIÊM LỖI TRÊN MỘT GIỜ BTC THẬT')+
      `<div class="rq-split">${section('Điểm đúng ở hạng đầu · AC@1','Hai nguồn ứng viên · Đồng hạng được chia điểm',compare)}
      ${section('Phiên điều tra Groq',escape(d.model),table(['Chỉ số','Kết quả'],[
        ['Số ca đã chạy',val(agent?.n)+' / '+val(d.n_scenarios)],['Kết luận được chấp nhận',val(agent?.accepted)],
        ['Trích dẫn hợp lệ',val(agent?.verified_citations)],['Thời gian trung vị',agent?.median_s==null?'—':val(agent.median_s,2)+' s'],['Tổng token',val(agent?.tokens)]]))}</div>`+
      section('Điểm theo từng lỗi','1 = đúng nguồn · 0 = sai hoặc bị từ chối · 0,5 = chia điểm · — = chưa chạy',
        table(['Lỗi tiêm','Sàn đích','Detector báo',...d.rows.map(r=>names[r.method])],
          d.cases.map(c=>[escape(labels[c.fault_type.slice(0,4)]||c.fault_type),escape(c.source),c.detector_hit?'Có':'Không',
            ...d.rows.map(m=>score(c.rows.find(r=>r.method===m.method)))])),escape(d.note))+
      section('Từ phát hiện đến chẩn đoán','Kết quả khi chỉ điều tra sau khi có cảnh báo đúng tín hiệu.',
        table(['Phương pháp','AC@1 khi đã phát hiện','Phát hiện và xếp đúng / tổng số ca'],
          d.rows.map(r=>[names[r.method],pct(r.conditional_ac1),pct(r.detection_gated_ac1)])),
        'Nếu bộ phát hiện bỏ sót lỗi, dự đoán đúng trên cửa sổ cho sẵn vẫn không được tính là phát hiện tự động thành công.')+sensitivity;
  }
  const body=selected?({c1,c2,c3}[id])(selected):section('Chưa có báo cáo khớp snapshot','Tải lại khi có kết quả đã xác minh.','');
  return `<div class="stack rq">${nav}${body}<small>Snapshot · ${escape(data.snapshot)} · Các kết quả đã lưu, không gọi API mô hình khi mở trang.</small></div>`;
}

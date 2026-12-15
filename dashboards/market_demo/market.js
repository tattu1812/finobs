export default function render({parentElement, data, setStateValue, setTriggerValue}) {
  const root=parentElement.querySelector('#market');
  const state=root.view || (root.view={study:data.open_study||'c1',page:data.open_live?'live':data.open_study?'research':data.open_ai?'ai':'markets',count:60,style:'candle',vn:true,offset:0});
  const {overview,candles,totals}=data, {source,symbol,quote}=candles;
  const sources=['binance','coinbase','kraken','vnstock'];
  const label={binance:'Binance',coinbase:'Coinbase',kraken:'Kraken',vnstock:'VNStock'};
  const primary={binance:'BTCUSDT',coinbase:'BTC-USD',kraken:'BTC/USD',vnstock:'FPT'};
  const colors={binance:'#f8bc28',coinbase:'#548aff',kraken:'#ac83ff',vnstock:'#31d19c'};
  const paths={
    inspect:'M17 10a7 7 0 1 1-14 0 7 7 0 0 1 14 0Zm-2 5 6 6M6 10h2l1-3 2 6 1-3h2',
    refresh:'M20 11a8 8 0 1 0-2 6M20 4v7h-7',
    download:'M12 3v12m-5-5 5 5 5-5M4 15v5h16v-5',
    check:'m5 12 4 4L19 6', external:'M13 4h7v7M20 4 10 14M9 5H4v15h15v-5',
    history:'M3 11a9 9 0 1 1 2 7M3 4v7h7M12 7v6l4 2',
    candle:'M7 2v4m0 10v6M4 6h6v10H4zM17 2v7m0 9v4M14 9h6v9h-6z',
    line:'M2 17l6-7 5 3 8-9M2 21h20',prev:'m15 6-6 6 6 6',next:'m9 6 6 6-6 6',
    time:'M21 12a9 9 0 1 0-18 0 9 9 0 0 0 18 0M12 6v6l4 2',
    table:'M3 4h18v16H3zM3 10h18M3 15h18M10 10v10',
  };
  const icon=(key,size=16)=>'<svg aria-hidden="true" width="'+size+'" height="'+size+'" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.85" stroke-linecap="round" stroke-linejoin="round"><path d="'+paths[key]+'"/></svg>';
  const logo={
    binance:'<path fill="#f6bf29" d="m16 1 9 9-3.2 3.2L16 7.5l-5.8 5.7L7 10zM1 16l4-4 4 4-4 4zm11 0 4-4 4 4-4 4zm11 0 4-4 4 4-4 4zM7 22l3.2-3.2 5.8 5.7 5.8-5.7L25 22l-9 9z"/>',
    coinbase:'<circle cx="16" cy="16" r="15" fill="#2d69ff"/><circle cx="16" cy="16" r="9.8" fill="#fff"/><rect x="12" y="12" width="8" height="8" rx="1.1" fill="#2d69ff"/>',
    kraken:'<path fill="#a680ff" d="M2 26V15a14 14 0 0 1 28 0v11a2.4 2.4 0 0 1-4.8 0v-5.5a1.45 1.45 0 0 0-2.9 0V26a2.4 2.4 0 0 1-4.8 0v-5.5a1.5 1.5 0 0 0-3 0V26a2.4 2.4 0 0 1-4.8 0v-5.5a1.45 1.45 0 0 0-2.9 0V26A2.4 2.4 0 0 1 2 26"/>',
    vnstock:'<rect x="1" y="1" width="30" height="30" rx="9" fill="#1eaf82"/><path d="M7 21l6-7 4 3 8-8m-6 0h6v6" fill="none" stroke="white" stroke-linecap="round" stroke-linejoin="round" stroke-width="2.5"/>',
  };
  const badge=s=>'<span class="logo"><svg viewBox="0 0 32 32" width="29" height="29" aria-hidden="true">'+logo[s]+'</svg></span>';
  const brand='<svg viewBox="0 0 34 34" width="31" height="31" aria-hidden="true"><rect fill="#a998ff" x="1" y="7" width="7" height="25" rx="2"/><path fill="#a998ff" d="M2 7 10 1h23l-7 7H3zm9 5h14l-7 7h-7z"/><path fill="#6b5ae0" d="m11 23 7-1-7 8z"/></svg>';
  const escape=s=>String(s).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
  const int=v=>Number(v).toLocaleString('vi-VN');
  const numeric=(v,p)=>Number(v).toLocaleString('vi-VN',{maximumFractionDigits:p});
  const fmt=v=>numeric(v,Math.abs(v)>=1000?3:Math.abs(v)>=1?6:10);
  const pct=v=>(v>0?'+':'')+v.toLocaleString('vi-VN',{minimumFractionDigits:2,maximumFractionDigits:2})+'%';
  const direction=v=>v<0?'negative':v>0?'positive':'';
  const movement=(a,b)=>(Number(b)/Number(a)-1)*100;
  const diff=a=>a.length>1?movement(a[0],a.at(-1)):0;
  const base=r=>r.symbol_canonical.split('-')[0];
  const sum=(ar,k)=>ar.reduce((v,r)=>v+Number(r[k]),0);
  const local=stamp=>new Date(Date.parse(stamp)+(state.vn?7:0)*3600000).toISOString();
  const date=(stamp,year=false)=>{let s=local(stamp);return s.slice(8,10)+'/'+s.slice(5,7)+(year?'/'+s.slice(0,4):'')};
  const clock=stamp=>local(stamp).slice(11,16);
  const when=stamp=>date(stamp)+' '+clock(stamp);
  const period=(first,last)=>date(first)===date(last)?date(first,true):date(first)+' – '+date(last,true);
  const bars=()=>candles.items.slice(-state.count);
  const order=['BTC','ETH','SOL','XRP','ADA','DOGE','ALGO','FPT','HPG','VCB','VNM','SSI','MWG','TCB','VIC','MBB','STB'];
  const priority=r=>order.indexOf(base(r))<0?100:order.indexOf(base(r));
  const bySource=s=>overview.items.filter(r=>r.source===s).sort((a,b)=>priority(a)-priority(b)||a.symbol.localeCompare(b.symbol));
  const group=bySource(source), current=group.find(r=>r.symbol===symbol);
  const key=(a,b)=>a===b?' active':'';
  const activeEngine=overview.backend===candles.backend?candles.backend:'mixed';
  const engine=b=>b==='trino'?'Trino':b==='duckdb'?'DuckDB':'Trino + DuckDB';
  const line=(values,color,id,w=92,h=32)=>{
    if(!values.length)return '';
    const a=values.map(Number),lo=Math.min(...a),hi=Math.max(...a);
    const pts=a.map((x,i)=>(2+(w-4)*i/Math.max(1,a.length-1)).toFixed(1)+','+(hi===lo?h/2:3+(h-6)*(hi-x)/(hi-lo)).toFixed(1));
    return `<svg aria-hidden="true" width="${w}" height="${h}" viewBox="0 0 ${w} ${h}" preserveAspectRatio="none"><defs><linearGradient id="${id}" x1="0" y1="0" x2="0" y2="1"><stop stop-color="${color}" stop-opacity=".24"/><stop offset="1" stop-color="${color}" stop-opacity="0"/></linearGradient></defs><polygon points="2,${h} ${pts.join(' ')} ${w-2},${h}" fill="url(#${id})"/><polyline points="${pts.join(' ')}" fill="none" stroke="${color}" stroke-width="1.65" stroke-linejoin="round" stroke-linecap="round"/></svg>`;
  };
  function header(){
    const pages={markets:'Thị trường',live:'Trực tiếp',coverage:'Nguồn dữ liệu',ai:'Điều tra AI',research:'Thực nghiệm',system:'Hệ thống'};
    const titles={markets:'Tổng quan thị trường',live:'Bảng giá trực tiếp',coverage:'Phạm vi dữ liệu',ai:'Điều tra nguyên nhân sự cố',research:'Kết quả thực nghiệm',system:'Trạng thái hệ thống'};
    const byline={
      markets:'4 nguồn  ·  '+overview.items.length+' mã  ·  '+int(sum(overview.items,'trade_count'))+' giao dịch',
      live:'4 nguồn · 40 mã · Lấy giá mới mỗi 3 giây',
      coverage:'Mỗi nguồn có khoảng thời gian riêng. Chọn một mã để xem biểu đồ.',
      ai:'Đối chiếu cảnh báo và bằng chứng từng bước với FinObs Agent',
      research:'Quan sát lịch sử, đối soát độc lập và thử nghiệm có nhãn',
      system:'Kết nối đến kho dữ liệu và kết quả xử lý theo lô'
    };
    return `<header class="top"><div class="wrap">
      <button class="brand" data-page="markets">${brand}<span>Fin<i>Obs</i></span></button>
      <nav>${Object.keys(pages).map(p=>`<button class="nav${key(state.page,p)}" data-page="${p}">${p==='ai'?icon('inspect',17):''}${pages[p]}</button>`).join('')}</nav>
      <div class="tools right"><span class="status"><i class="dot ${state.page==='live'?(feed?.state==='running'&&!failed?'':'warn'):activeEngine==='trino'?'':'warn'}"></i>${state.page==='live'?'API thị trường':engine(activeEngine)}</span>
      <span class="vrule"></span><a class="action classic" href="/?classic=1" target="_blank" rel="noopener">Phân tích nâng cao ${icon('external',14)}</a>
      <button class="iconbtn" data-act="refresh" aria-label="Tải lại" title="Tải lại dữ liệu">${icon('refresh')}</button></div>
    </div></header><main class="wrap">
      <div class="titlebar row between"><div><h1>${titles[state.page]}</h1><p class="subtitle">${byline[state.page]}</p></div>
      <div class="tools"><span class="chip">${icon('history')}${state.page==='live'?'Phiên thu riêng':state.page==='research'?'Báo cáo đã lưu':state.page==='ai'?'Phân tích chỉ đọc':'Dữ liệu lịch sử'}</span>${state.page==='research'?'<span class="chip">Ngày UTC</span>':`<button class="chip" data-act="tz" title="Đổi múi giờ">${icon('time')}${state.vn?'Giờ Việt Nam · UTC+7':'Giờ quốc tế · UTC'}</button>`}</div></div>
      ${activeEngine==='trino'||state.page==='live'||state.page==='ai'||state.page==='research'?'':'<div class="note attention">Đang dùng bản dự phòng cho một phần hoặc toàn bộ dữ liệu. Xem chi tiết ở Hệ thống.</div>'}`;
  }
  function cards(){
    return '<div class="cards">'+sources.map((s,i)=>{
      const list=bySource(s),r=list.find(o=>o.symbol===primary[s])||list[0];
      if(!r) return '<div class="panel item">'+label[s]+' · Chưa có dữ liệu</div>';
      const first=list.map(o=>o.first_minute).sort()[0],last=list.map(o=>o.last_minute).sort().at(-1);
      return `<button class="venue ${source===s?'selected':''}" data-source="${s}" aria-label="${label[s]}" aria-pressed="${source===s}">
      <span class="row between"><span class="row">${badge(s)}<strong>${label[s]}</strong></span>
      <span class="check">${source===s?icon('check',13):''}</span></span>
      <span class="row summary"><span><span class="amount">${int(sum(list,'trade_count'))}</span><br><span class="meta">Giao dịch · ${list.length} mã</span></span>
      <span class="preview" title="${base(r)} · ${r.sparkline.length} giá đóng cửa gần nhất">${line(r.sparkline,colors[s],'venue'+i,94,38)}</span></span>
      <span class="range row between"><span>${period(first,last)}</span><span class="mini">${escape(base(r))} · ${r.sparkline.length} nến</span></span></button>`
    }).join('')+'</div>';
  }
  function watchlist(){
    return `<aside class="panel list"><div class="row between listhead"><h2>Danh sách mã</h2><small>${label[source]} · ${quote}</small></div>
      <div class="asset header"><span>Mã</span><span>Xu hướng</span><span>Giá cuối</span><span>Thay đổi</span></div>
      ${group.map((r,i)=>{
        const delta=diff(r.sparkline);
        return `<button data-sym="${escape(r.symbol)}" aria-label="${escape(r.symbol)}" aria-pressed="${r.symbol===symbol}" class="asset ${r.symbol===symbol?'selected':''}">
        <span>${escape(base(r))}</span>${line(r.sparkline,delta<0?'#ff7088':delta>0?'#39dab0':'#8091ac','asset'+i,60,23)}
        <span>${fmt(r.close)}</span><span class="${direction(delta)}">${pct(delta)}</span></button>`
      }).join('')}<div class="note">So sánh tối đa 20 nến có giao dịch gần nhất.</div></aside>`
  }
  function market(){
    const all=bars(), first=all[0],last=all.at(-1),delta=movement(first.open,last.close);
    const name=base(current),snapshot=sum(all,'snapshot_count');
    const pilot=source==='binance'||source==='coinbase';
    const instrument=source==='vnstock'?name:name+'/'+quote;
    return cards()+`<div class="primary"><section class="panel chartbox">
    <div class="row between charthead">
      <div class="instrument"><span class="ticker ${name==='BTC'?'btc':''}">${name==='BTC'?'₿':escape(name.slice(0,3))}</span>
      <span class="product">${escape(instrument)}</span><span class="small">${label[source]} · 1 phút</span></div>
      <div class="tools">
        <div class="seg" title="Số nến gần nhất"><small style="padding:0 4px">Nến</small>${[30,60,120,360].map(n=>`<button data-count="${n}" class="${key(state.count,n)}" title="${n} nến gần nhất">${n}</button>`).join('')}</div>
        <div class="seg">${['candle','line'].map(k=>`<button class="${key(state.style,k)}" data-style="${k}" aria-label="${k==='line'?'Đường giá':'Biểu đồ nến'}" title="${k==='line'?'Đường giá':'Biểu đồ nến'}">${icon(k,17)}</button>`).join('')}</div>
      </div>
    </div>
    <div class="stats">
      <div><small>Giá đóng cửa · ${quote}</small><div class="price">${fmt(last.close)} <span title="Từ giá mở cửa nến đầu đến giá đóng cửa nến cuối" class="change ${direction(delta)}">${pct(delta)}</span></div></div>
      <div><small>Cao nhất</small><div class="val">${fmt(Math.max(...all.map(b=>Number(b.high))))}</div></div>
      <div><small>Thấp nhất</small><div class="val">${fmt(Math.min(...all.map(b=>Number(b.low))))}</div></div>
      <div><small>Giao dịch</small><div class="val">${int(sum(all,'trade_count'))}</div></div>
    </div>
    <div id="plot" role="img" aria-label="Giá và khối lượng ${escape(instrument)}"><svg></svg><div id="tip" hidden></div></div>
    <div class="row between chartfoot"><span>${when(first.minute)} – ${when(last.minute)} · ${all.length} nến có lệnh</span>
    ${pilot&&name==='BTC'?`<button class="textaction" data-act="pilot">${data.pilot?'Về nến mới nhất':'Xem giờ BTC 05/12'} ${icon('next',14)}</button>`:''}
    ${!pilot?`<span>${int(snapshot)} lệnh từ lịch sử sàn</span>`:''}</div>
    ${!pilot?`<div class="note ${snapshot===sum(all,'trade_count')?'attention':''}">${snapshot===sum(all,'trade_count')?'Chỉ có dữ liệu sàn trả về khi kết nối. ':''}Chỉ hiển thị phút có lệnh, khoảng trống thời gian được thu gọn.${source==='vnstock'?' Giá gốc VCI, khối lượng theo cổ phiếu.':''}</div>`:''}
    </section>${watchlist()}</div>`+table();
  }
  function table(){
    const all=bars().reverse(), page=all.slice(state.offset,state.offset+8);
    return `<section class="panel"><div class="row between tabletop"><h2>Chi tiết nến</h2><button class="action" data-act="csv">${icon('download')}Tải CSV</button></div>
    <div class="tabular"><table><thead><tr>${['Thời gian','Mở cửa','Cao nhất','Thấp nhất','Đóng cửa','Khối lượng','Giao dịch'].map(v=>'<th>'+v+'</th>').join('')}</tr></thead>
    <tbody>${page.map(r=>`<tr><td>${when(r.minute)}</td><td>${fmt(r.open)}</td><td>${fmt(r.high)}</td><td>${fmt(r.low)}</td><td class="${direction(+r.close-r.open)}">${fmt(r.close)}</td><td>${numeric(r.volume,12)}</td><td>${int(r.trade_count)}</td></tr>`).join('')}</tbody></table></div>
    <div class="row pager"><span>${state.offset+1}–${state.offset+page.length} / ${all.length}</span>
    <button class="iconbtn" data-act="prev" aria-label="Trang trước" ${state.offset===0?'disabled':''}>${icon('prev',14)}</button>
    <button class="iconbtn" data-act="next" aria-label="Trang sau" ${state.offset+8>=all.length?'disabled':''}>${icon('next',14)}</button></div></section>`
  }
  function coverage(){
    return '<div class="stack">'+sources.map(s=>{
      const list=bySource(s);
      return `<section class="panel"><div class="row between tabletop"><div class="row">${badge(s)}<h2>${label[s]}</h2></div>
      <small>${int(sum(list,'trade_count'))} giao dịch · ${int(sum(list,'candle_count'))} nến</small></div>
      <div class="tabular"><table><thead><tr>${['Mã gốc','Nến đầu','Nến cuối','Giao dịch','Nến 1 phút',...(list[0].snapshot_count==null?[]:['Thu trực tiếp','Từ lịch sử sàn'])].map(v=>'<th>'+v+'</th>').join('')}</tr></thead>
      <tbody>${list.map(r=>`<tr><td><button class="textaction" data-source="${s}" data-sym="${escape(r.symbol)}">${escape(r.symbol)} ${icon('next',14)}</button></td>
      <td>${when(r.first_minute)}</td><td>${when(r.last_minute)}</td><td>${int(r.trade_count)}</td><td>${int(r.candle_count)}</td>
      ${r.snapshot_count==null?'':`<td>${int(r.trade_count-r.snapshot_count)}</td><td>${int(r.snapshot_count)}</td>`}</tr>`).join('')}</tbody></table></div>
      <div class="note">${s==='vnstock'?'VCI · Giá bằng VND. Một lần truy vấn VIC hết thời gian chờ, sau đó nhận thêm 8 giao dịch.':s==='kraken'?'Giao dịch Kraken qua WebSocket và lịch sử sàn. Dữ liệu từng mã có thể gián đoạn.':'Nến Gold từ giao dịch Silver, sau khi lọc trễ và loại bản ghi trùng.'}</div></section>`
    }).join('')+'</div>';
  }
  function checks(){
    const health=data.health;
    const rows=(health?.items||[]).map(r=>`<tr>
      <td><a class="textaction" href="${escape(r.url)}" target="_blank" rel="noopener">${escape(r.name)} ${icon('external',13)}</a></td>
      <td>${escape(r.note)}</td><td class="${r.ok?'positive':'negative'}">${r.ok?'Sẵn sàng':'Cần kiểm tra'}</td>
    </tr>`).join('');
    return `<section class="panel"><div class="row between tabletop"><h2>Dịch vụ cục bộ</h2>
      <button class="action" data-act="check">${icon('refresh')}${health?'Kiểm tra lại':'Kiểm tra dịch vụ'}</button></div>
      ${health?`<div class="note">Đã kiểm tra lúc ${when(health.checked)} · ${health.items.filter(v=>v.ok).length}/${health.items.length} dịch vụ sẵn sàng</div>
        <div class="tabular"><table><thead><tr><th>Dịch vụ</th><th>Phản hồi</th><th>Trạng thái</th></tr></thead><tbody>${rows}</tbody></table></div>`:''}
      <div class="note">Tab Trực tiếp đọc phiên thu riêng qua API. Đích producer trong Prometheus thuộc luồng Kafka thử nghiệm, độc lập với bộ thu bảng giá.</div>
    </section>`;
  }
  function system(){
    const extra=overview.items.filter(r=>r.snapshot_count!==null);
    const card=(t,v,desc)=>`<section class="panel item"><span>${t}</span><b>${v}</b><span>${desc}</span></section>`;
    return `<div class="stack"><div class="cards">
    ${card('Truy vấn tổng quan',engine(overview.backend),overview.items.length+' mã từ 4 nguồn')}
    ${card('Truy vấn nến',engine(candles.backend),label[source]+' · '+escape(symbol))}
    ${card('API lịch sử','Đã nhận dữ liệu','FastAPI · chế độ chỉ đọc')}
    ${card('Thu trực tiếp','Đã kết thúc','14/12/2026 · 13:30–13:35 UTC+7')}
    </div>
    ${checks()}
    <section class="panel item"><h2>Kho lịch sử · Binance và Coinbase</h2>
    <p class="explain">Spark Batch → Iceberg trên MinIO → Trino → FastAPI → Streamlit. Số liệu dưới đây lấy từ báo cáo đối soát của snapshot ${escape(data.snapshot)}.</p>
    <div class="tabular"><table><thead><tr><th>Tầng</th><th>Số bản ghi</th><th>Chi tiết</th></tr></thead><tbody>
    <tr><td>Bronze</td><td>${int(totals.bronze)}</td><td>Bản ghi gốc</td></tr>
    <tr><td>Silver</td><td>${int(totals.silver)}</td><td>Loại ${int(totals.late)} lệnh trễ và ${int(totals.duplicates)} bản ghi trùng</td></tr>
    <tr><td>Gold · OHLCV</td><td>${int(totals.ohlcv)}</td><td>Nến một phút</td></tr>
    <tr><td>Gold · Spread</td><td>${int(totals.spread)}</td><td>Chênh lệch giá giữa các sàn</td></tr>
    </tbody></table></div></section>
    <section class="panel item"><h2>Dữ liệu bổ sung · Kraken và VNStock</h2>
    <p class="explain">${int(sum(extra,'trade_count'))} giao dịch riêng biệt, gồm ${int(sum(extra,'trade_count')-sum(extra,'snapshot_count'))} giao dịch thu trực tiếp và ${int(sum(extra,'snapshot_count'))} giao dịch từ lịch sử sàn. API tính nến theo phút khi truy vấn bảng Iceberg bổ sung. Dữ liệu này nằm ngoài snapshot gốc.</p></section>
    <section class="panel item"><h2>Công cụ</h2><p class="explain">Các truy vấn có thể dùng bộ nhớ đệm. Khi Trino không khả dụng, API đọc bản đối soát DuckDB và Parquet. Bản phân tích nâng cao dùng phạm vi lịch sử ban đầu.</p>
    <div class="tools">${[[data.api+'/docs','FastAPI'],[data.api+'/demo/live','API trực tiếp'],['http://127.0.0.1:18094/metrics','Số liệu bộ thu'],['http://127.0.0.1:18083','Trino'],['/?classic=1','Phân tích nâng cao'],['http://127.0.0.1:8501/market_data','Bản dự phòng']].map(([url,title])=>`<a class="action" href="${escape(url)}" target="_blank" rel="noopener">${title} ${icon('external',14)}</a>`).join('')}</div></section></div>`;
  }
  function ai(){
    return renderInvestigation({data,state,key,icon,escape,int,numeric,when});
  }
  let observer, liveTimer, liveRequest, feed, failed=false, disposed=false;
  function live(){
    return renderLive({feed,failed,state,sources,primary,label,colors,badge,icon,escape,base,fmt,int,line,clock,when,key});
  }
  function stopLive(){
    clearTimeout(liveTimer);
    liveTimer=null;
    liveRequest?.abort();
    liveRequest=null;
  }
  async function syncLive(){
    if(disposed||liveRequest||state.page!=='live')return;
    clearTimeout(liveTimer);
    const controller=new AbortController();
    liveRequest=controller;
    const timeout=setTimeout(()=>controller.abort(),6000);
    try{
      const response=await fetch(data.api+'/demo/live',{signal:controller.signal,cache:'no-store',credentials:'omit'});
      if(!response.ok)throw Error();
      const next=await response.json();
      if(liveRequest!==controller)return;
      feed=next;
      failed=false;
    }catch{failed=true}
    finally{
      clearTimeout(timeout);
      if(!disposed&&liveRequest===controller&&state.page==='live'){
        liveRequest=null;
        root.querySelector('.top .status .dot')?.classList.toggle('warn',failed||feed?.state!=='running');
        const panel=root.querySelector('#live-feed');
        if(panel){
          const focused=panel.contains(panel.getRootNode().activeElement)?panel.getRootNode().activeElement:null;
          const marker=focused?.dataset?['feed','ticker','style','count','act'].find(k=>focused.dataset[k]):null;
          observer?.disconnect();
          panel.innerHTML=live();
          if(marker)panel.querySelector('[data-'+marker+'="'+CSS.escape(focused.dataset[marker])+'"]')?.focus({preventScroll:true});
          watchChart();
        }
        liveTimer=setTimeout(syncLive,document.hidden?12000:3000);
      }
    }
  }
  function watchChart(){
    const plot=root.querySelector('#plot');
    if(plot){observer=new ResizeObserver(draw);observer.observe(plot);draw()}
  }
  function draw(){
    const liveRow=state.page==='live'?feed?.publication?.items.find(x=>x.source===(state.liveSource||'binance')&&
      x.symbol===(state.liveSymbol||primary[state.liveSource||'binance'])):null;
    const box=root.querySelector('#plot');
    if(!box)return;
    const svg=box.querySelector('svg'), tip=box.querySelector('#tip');
    const w=box.clientWidth,h=box.clientHeight, ar=liveRow?liveRow.candles.slice(-state.count):bars(), n=ar.length;
    if(w<120||!h||!n)return;
    tip.hidden=true;
    const lo=Math.min(...ar.map(b=>+b.low)),hi=Math.max(...ar.map(b=>+b.high));
    const margin=Math.max(hi-lo,hi*.0001)*.1, range=hi-lo+margin*2;
    const x0=6,x1=w-Math.max(65,fmt(hi).length*7+14),y0=11,y1=Math.round(h*.68),bottom=h-26;
    const step=(x1-x0)/n, x=i=>x0+(i+.5)*step, y=v=>y0+((hi+margin)-v)/range*(y1-y0);
    const volume=Math.max(...ar.map(b=>Number(b.volume)))||1;
    const col=r=>+r.close>=+r.open?'#30d6ac':'#fa6c82';
    const tick=v=>numeric(v,Math.max(0,Math.min(10,Math.ceil(-Math.log10(range/5))+1)));
    const txt=(a,b,v,anchor='start',fill='#92a1b8')=>`<text x="${a}" y="${b}" fill="${fill}" text-anchor="${anchor}" font-size="11">${v}</text>`;
    const grid=(a,b,c,d,stroke='#222b39',dash='')=>`<line x1="${a}" y1="${b}" x2="${c}" y2="${d}" stroke="${stroke}" stroke-dasharray="${dash}"/>`;
    let html='';
    for(let i=0;i<=4;i++){
      const v=hi+margin-range*i/4;
      html+=grid(x0,y(v),x1,y(v));
      if(Math.abs(y(v)-y(ar.at(-1).close))>16)html+=txt(x1+8,y(v)+4,tick(v));
    }
    const dates=date(ar[0].minute)!==date(ar.at(-1).minute);
    const ticks=Math.max(2,Math.min(n,Math.floor((x1-x0)/(dates?93:64))));
    for(let k=0;k<ticks;k++){
      let i=Math.round(k*(n-1)/(ticks-1));
      if(n===1&&k)break;
      html+=grid(x(i),y0,x(i),bottom,'#1d2635')+txt(x(i),h-6,dates?when(ar[i].minute):clock(ar[i].minute),n===1?'middle':k===0?'start':k===ticks-1?'end':'middle');
    }
    html+=grid(x0,bottom,x1,bottom)+txt(x0,y1+19,'Khối lượng · '+((liveRow||current).source==='vnstock'?'CP':escape(base(liveRow||current))));
    let linePoints=[],bw=Math.max(.8,Math.min(18,step*.66));
    ar.forEach((r,i)=>{
      const a=x(i), t=y(r.open), b=y(r.close),color=col(r), vol=(bottom-y1-25)*r.volume/volume;
      html+=`<rect x="${a-bw/2}" y="${bottom-vol}" width="${bw}" height="${vol}" fill="${color}" opacity=".52"/>`;
      if(state.style==='line')linePoints.push(a+','+b);
      else html+=grid(a,y(r.high),a,y(r.low),color)+`<rect x="${a-bw/2}" y="${Math.min(t,b)}" width="${bw}" height="${Math.max(1.5,Math.abs(b-t))}" fill="${color}" rx=".6"/>`;
    });
    if(linePoints.length){
      html+=`<defs><linearGradient id="fade" x1="0" y1="0" x2="0" y2="1"><stop stop-color="#a99cff" stop-opacity=".26"/><stop offset="1" stop-color="#a99cff" stop-opacity="0"/></linearGradient></defs>
      <polygon points="${x(0)},${y1} ${linePoints.join(' ')} ${x(n-1)},${y1}" fill="url(#fade)"/><polyline points="${linePoints.join(' ')}" stroke="#a99cff" stroke-width="2.3" fill="none" stroke-linejoin="round"/>
      <circle cx="${x(n-1)}" cy="${y(ar.at(-1).close)}" r="3.5" fill="#c0baff"/>`;
    }
    const last=ar.at(-1), final=y(last.close), color=state.style==='line'?'#b7aaff':col(last);
    html+=grid(x0,final,x1,final,color,'3 4')+`<rect x="${x1}" y="${final-10}" width="${w-x1}" height="20" rx="4" fill="${color}"/>`+txt((w+x1)/2,final+4,fmt(last.close),'middle','#051921');
    html+='<g class="guide" style="display:none"><line y1="3" y2="'+bottom+'" stroke="#97a3ba" stroke-dasharray="4 4"/><circle r="4" fill="#fff"/></g>';
    svg.setAttribute('viewBox','0 0 '+w+' '+h);
    svg.innerHTML=html;
    const guide=svg.querySelector('.guide');
    svg.onpointermove=e=>{
      const i=Math.max(0,Math.min(n-1,Math.floor((e.offsetX-x0)/step))),r=ar[i];
      guide.style.display='';
      guide.setAttribute('transform','translate('+x(i)+',0)');
      guide.lastChild.setAttribute('cy',y(r.close));
      tip.style.left=(x(i)>w/2?6:w-189)+'px';
      tip.hidden=false;
      tip.innerHTML='<strong>'+when(r.minute)+' · '+escape(liveRow?.quote||quote)+'</strong>'+[['Mở cửa',r.open],['Cao nhất',r.high],['Thấp nhất',r.low],['Đóng cửa',r.close],['Khối lượng',r.volume],['Giao dịch',r.trade_count]].map(([t,v])=>'<div class="row between">'+t+'<b>'+numeric(v,12)+'</b></div>').join('');
    };
    svg.onpointerleave=()=>{guide.style.display='none';tip.hidden=true};
  }
  function paint(){
    observer?.disconnect();
    if(state.page!=='live')stopLive();
    root.dataset.revision=String(data.revision);
    root.classList.remove('refreshing');
    root.innerHTML=header()+({markets:market,live:()=>'<div id="live-feed">'+live()+'</div>',coverage,ai,research:()=>renderResearch({data,state,key,icon,escape,int,numeric}),system}[state.page])()+`<div class="row between footer"><span>FinObs · ${state.page==='live'?'Phiên thu riêng':'Dữ liệu lịch sử'} · ${state.page==='research'?'UTC':state.vn?'UTC+7':'UTC'}</span><a class="textaction" href="/?classic=1" target="_blank" rel="noopener">Phân tích nâng cao ${icon('external',13)}</a></div></main>`;
    watchChart();
    if(state.page==='live'&&!liveTimer)syncLive();
    const nav=root.querySelector('nav'), active=nav?.querySelector('.active');
    if(active&&nav.scrollWidth>nav.clientWidth)nav.scrollLeft=active.offsetLeft-nav.offsetLeft-30;
  }
  function choose(src,sym,pilot=false){
    state.offset=0;state.page='markets';
    if(src===source && sym===symbol && data.pilot===pilot){paint();return}
    root.classList.add('refreshing');
    root.insertAdjacentHTML('beforeend','<div class="loading">Đang tải '+label[src]+'…</div>');
    setStateValue('choice',{source:src,symbol:sym,pilot});
  }
  root.onclick=e=>{
    const btn=e.target.closest('button');
    if(!btn||btn.disabled)return;
    const a=btn.dataset;
    if(a.caseId){state.aiCase=a.caseId;state.aiTab='cases'}
    if(a.study)state.study=a.study;
    if(a.feed){state.liveSource=a.feed;state.liveSymbol=primary[a.feed]}
    if(a.ticker)state.liveSymbol=a.ticker;
    if(a.act==='sync'||(a.act==='refresh'&&state.page==='live')){syncLive();return}
    if(a.hour){
      root.querySelector('[data-hour][aria-pressed=true]')?.setAttribute('aria-pressed','false');
      btn.setAttribute('aria-pressed','true');
      root.querySelector('[data-hour-detail]').textContent=a.hour;
      return;
    }
    if(a.aiTab)state.aiTab=a.aiTab;
    if(a.mode){
      const case_id=state.aiCase;
      root.classList.add('refreshing');
      root.querySelectorAll('[data-mode]').forEach(b=>{b.disabled=true});
      root.insertAdjacentHTML('beforeend','<div class="loading" role="status">Đang '+(a.mode==='llm'?'điều tra bằng AI':a.mode==='replay'?'mở báo cáo':'kiểm tra dữ liệu')+'…</div>');
      setTriggerValue('investigate',{case_id,mode:a.mode});return;
    }
    if(a.page){
      if((a.page==='live')!==(state.page==='live'))state.count=60;
      state.page=a.page;state.offset=0;
    }
    if(a.source||a.sym){
      const s=a.source||source;
      if(state.page==='coverage')root.scrollIntoView({block:'start'});
      choose(s,a.sym||primary[s]);return;
    }
    if(a.count){state.count=Number(a.count);state.offset=0}
    if(a.style)state.style=a.style;
    switch(a.act){
      case 'check':
        btn.disabled=true;btn.textContent='Đang kiểm tra…';
        setTriggerValue('check',Date.now());return;
      case 'refresh':
        btn.disabled=true;
        btn.classList.add('rotating');
        setTriggerValue('refresh',Date.now());return;
      case 'pilot':state.count=60;choose(source,symbol,!data.pilot);return;
      case 'tz':state.vn=!state.vn;break;
      case 'next':state.offset+=8;break;
      case 'prev':state.offset=Math.max(0,state.offset-8);break;
      case 'report':{
        const report=data.research?.[state.study];
        if(!report)return;
        const url=URL.createObjectURL(new Blob([JSON.stringify(report,null,2)],{type:'application/json'}));
        const link=document.createElement('a');link.href=url;link.download='finobs-'+state.study+'.json';
        link.click();setTimeout(()=>URL.revokeObjectURL(url),5000);return;
      }
      case 'csv':{
        const fields=['minute','open','high','low','close','volume','trade_count','snapshot_count'];
        const csv=['source,symbol,quote,'+fields.join(','),...bars().map(b=>[source,symbol,quote,...fields.map(f=>b[f])].join(','))].join('\r\n');
        const url=URL.createObjectURL(new Blob([csv],{type:'text/csv;charset=utf-8;'}));
        const a=document.createElement('a');a.download=source+'-'+base(current)+'-1m.csv';a.href=url;a.click();setTimeout(()=>URL.revokeObjectURL(url),5000);return;
      }
    }
    paint();
  };
  paint();
  return ()=>{disposed=true;stopLive();observer?.disconnect();root.onclick=null};
}

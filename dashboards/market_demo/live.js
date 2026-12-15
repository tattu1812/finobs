// Keep the rolling feed separate from the frozen, verified historical OHLCV.
function renderLive({feed,failed,state,sources,primary,label,colors,badge,icon,escape,base,fmt,int,line,clock,when,key}){
  if(!feed?.publication){
    const note=failed?'Không kết nối được API. Đang thử lại…':feed?'Chưa có dữ liệu từ bộ thu. Đang chờ phiên mới…':'Đang kết nối với bộ thu…';
    return '<section role="status" class="panel item">'+note+'</section>';
  }
  const p=feed.publication;
  const status={live:'Đang nhận',stale:'Chậm cập nhật',snapshot:'Dữ liệu khi kết nối',closed:'Ngoài phiên',
    disconnected:'Mất kết nối',connecting:'Đang chờ',stopped:'Đã dừng'};
  const online=feed.state==='running'&&!failed;
  const src=state.liveSource||'binance',symbol=state.liveSymbol||primary[src];
  const rows=p.items.filter(r=>r.source===src);
  const r=rows.find(x=>x.symbol===symbol)||rows[0];
  const arr=r.candles.slice(-state.count),last=arr.at(-1);
  const time=t=>t?when(t)+':'+new Date(t).toISOString().slice(17,19):'—';
  const freshness=s=>online?status[s.status]:failed?'Mất kết nối':'Đã dừng';
  const liveClass=s=>online&&s.status==='live'?'positive':'live-warn';
  const cards=sources.map((s,i)=>{
    const f=p.sources[s], main=p.items.find(t=>t.source===s&&t.symbol===primary[s]);
    return `<button data-feed="${s}" aria-pressed="${s===src}" class="venue ${s===src?'selected':''}">
      <span class="row between"><span class="row">${badge(s)}<strong>${label[s]}</strong></span>
      <span class="small ${liveClass(f)}">${freshness(f)}</span></span>
      <span class="row summary"><span><span class="amount">${int(f.live_count)}</span><br><span class="meta">Giao dịch mới</span></span>
      <span class="preview">${line(main?.candles.slice(-20).map(c=>c.close)||[],colors[s],'feed'+i,94,38)}</span></span>
      <span class="range row between"><span>${time(f.last_received_at)}</span><span class="mini">${int(f.snapshot_count)} có sẵn</span></span></button>`;
  }).join('');
  const watch=`<aside class="panel list"><div class="row between listhead"><h2>${label[src]} · ${escape(r.quote)}</h2><small>10 mã</small></div>
    <div class="asset header"><span>Mã</span><span>Xu hướng</span><span>Giá cuối</span><span>Lệnh mới</span></div>
    ${rows.map((x,i)=>`<button data-ticker="${escape(x.symbol)}" aria-pressed="${x.symbol===symbol}" class="asset ${x.symbol===symbol?'selected':''}">
      <span>${escape(base(x))}</span>${line(x.candles.slice(-20).map(c=>c.close),colors[src],'lt'+i,60,23)||'<span></span>'}
      <span>${x.close==null?'—':fmt(x.close)}</span><span>${int(x.live_count)}</span></button>`).join('')}
    <div class="note">Số lệnh mới tính từ lúc mở phiên thu. Biểu đồ nhỏ dùng tối đa 20 nến.</div></aside>`;
  const news=failed?'Mất kết nối với API. Đang hiển thị lần nhận cuối.':
    feed.state==='expired'?'Bộ thu đã ngừng cập nhật. Số liệu bên dưới là lần nhận cuối.':
    !online?'Phiên thu đã kết thúc. Đang xem bản ghi cuối của phiên.':
    'Cập nhật '+time(p.updated_at)+' · Phiên thu từ '+clock(p.started_at)+' đến '+clock(p.expires_at);
  const volume=arr.reduce((a,b)=>a+Number(b.volume),0);
  return `<div class="row between feed-info"><span role="status" data-feed-time="${escape(p.updated_at)}" class="${online?'':'live-warn'}">${news}</span>
    <button class="textaction" data-act="sync">${icon('refresh',14)} Lấy giá mới</button></div>
    <div class="cards">${cards}</div>
    <div class="primary"><section class="panel chartbox"><div class="row between charthead">
      <div class="instrument"><span class="product">${escape(r.symbol)}</span><span class="small">${label[src]} · 1 phút</span>
        <span class="small ${liveClass(r)}">${freshness(r)}</span></div>
      <div class="tools"><div class="seg">${[15,30,60].map(n=>`<button data-count="${n}" class="${key(Math.min(60,state.count),n)}">${n} nến</button>`).join('')}</div>
      <div class="seg">${['candle','line'].map(k=>`<button class="${key(state.style,k)}" data-style="${k}" aria-label="${k==='line'?'Đường giá':'Biểu đồ nến'}">${icon(k,17)}</button>`).join('')}</div></div>
    </div>
    <div class="stats"><div><small>Giá gần nhất · ${escape(r.quote)}</small><div class="price" data-last-price>${r.close==null?'—':fmt(r.close)}</div></div>
    <div><small>Lệnh mới</small><div class="val">${int(r.live_count)}</div></div>
    <div><small>Lệnh có sẵn</small><div class="val">${int(r.snapshot_count)}</div></div>
    <div><small>Khối lượng · ${arr.length} nến</small><div class="val">${last?fmt(volume):'—'}</div></div></div>
    ${last?'<div id="plot" role="img" aria-label="Giá và khối lượng trực tiếp"><svg></svg><div id="tip" hidden></div></div>':
      '<div class="item">Chưa có giao dịch cho mã này trong phiên thu. Hãy chọn mã khác hoặc chờ sàn gửi lệnh.</div>'}
    <div class="row between chartfoot"><span>Giao dịch cuối · ${time(r.last_event_at)}</span><span>${arr.length} nến có lệnh</span></div>
    <div class="note">Nến cuối có thể còn thay đổi. Nến dùng cả các lệnh có sẵn do sàn gửi khi kết nối. Phút không có giao dịch được thu gọn.${src==='vnstock'?' Giá từ VCI, khối lượng tính theo cổ phiếu.':''}</div></section>
    ${watch}</div>`;
}

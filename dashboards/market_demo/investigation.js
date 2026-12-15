function renderInvestigation({data,state,key,icon,escape,int,numeric,when}){
  const {cases=[],benchmark={},model,llm_ready}=data.ai||{};
  const recent=data.ai_result||data.ai?.recent;
  const current=cases.find(c=>c.id===state.aiCase)||cases.find(c=>c.id===recent?.case_id)||cases[0];
  const result=current && recent?.case_id===current.id?recent:null;
  if(current)state.aiCase=current.id;
  const tab=state.aiTab||'cases';
  const safe=v=>escape(v??'—');
  const pill=(label,tone='')=>`<span class="ai-tag ${tone}">${safe(label)}</span>`;
  const sourceNames={binance:'Binance',coinbase:'Coinbase',kraken:'Kraken',vnstock:'VNStock'};
  const kind={historical:'Dữ liệu thật',integration:'Cụm kiểm thử',synthetic:'Mô phỏng'};
  const tools={read_incident:'Đọc sự cố',read_metrics:'Đối chiếu chỉ số',read_lineage:'Truy vết dữ liệu',query_table:'Truy vấn bảng',read_config:'Kiểm tra cấu hình'};
  const times=c=>[c.start,c.end].filter(x=>Number.isFinite(Date.parse(x))).map(when).join(' – ');
  const modes={local:'Phân tích cục bộ',llm:'LLM trực tiếp',replay:'LLM thật · Đã lưu'};
  const status={
    completed:'Hoàn thành',partial:'Thiếu một phần dữ liệu',rate_limited:'Đã chạm hạn mức API',
    timeout:'Hết thời gian chờ',unavailable:'Chưa thể kết nối dịch vụ',provider_error:'Lỗi khi gọi dịch vụ',
    rejected_unverified:'Thiếu bằng chứng hợp lệ',token_budget_exceeded:'Đã hết ngân sách token',
    max_steps_exceeded:'Đã hết số bước điều tra',invalid_output:'Kết quả không hợp lệ',
    busy:'Đang có phiên điều tra khác',disabled:'Chưa bật LLM',error:'Điều tra không thành công'
  };
  const tabs=`<div class="row between ai-bar">
    <div class="seg">${[['cases','Sự cố'],['bench','So sánh RCA']].map(([id,title])=>
      `<button class="${key(tab,id)}" aria-pressed="${tab===id}" data-ai-tab="${id}">${title}</button>`).join('')}</div>
    <span class="status"><i class="dot ${llm_ready?'':'warn'}"></i>${llm_ready?'Đã cấu hình '+safe(model):'Chưa bật LLM trực tiếp'}</span>
    </div>`;
  function compare(){
    const names={heuristic:'Heuristic',baro:'BARO',rcd:'RCD',hybrid:'Hybrid',agent:'Agent'};
    const rows=benchmark?.rows||[];
    if(!rows.length)return '<div class="panel item">Chưa có báo cáo đánh giá trên sự cố có nhãn.</div>';
    return `<section class="panel"><div class="row between tabletop">
      <h2>Độ chính xác của lựa chọn đầu tiên</h2>${pill('Kịch bản mô phỏng','amber')}</div>
      <div class="tabular"><table><thead><tr><th>Phương pháp</th><th>Đúng / Tổng</th><th>AC@1</th><th>Trích dẫn đã xác minh</th><th>Thời gian</th><th>Token</th><th>Trạng thái</th></tr></thead>
      <tbody>${rows.map(row=>`<tr>
        <td><b>${safe(names[row.method]||row.method)}</b> ${safe(row.prompt_version||'')}${row.model?'<br><small>'+safe(row.model)+'</small>':''}</td>
        <td>${safe(row.correct)} / ${safe(row.n)}</td><td>${row.ac1==null?'—':numeric(row.ac1*100,1)+'%'}</td>
        <td>${safe(row.verified_citations)}</td>
        <td>${row.elapsed_seconds==null?'—':numeric(row.elapsed_seconds,3)+' s'}</td>
        <td>${row.tokens==null?'—':int(row.tokens)}</td>
        <td>${pill(status[row.status]||row.status||'Đã đánh giá',row.status==='rejected_unverified'?'amber':'mint')}</td></tr>`).join('')}</tbody></table></div>
      <div class="note ai-remark">AC@1 đo tỷ lệ sự cố có tài sản đúng ở vị trí đầu tiên.
        ${safe(benchmark.note||'Kết quả trên kịch bản mô phỏng chưa thể hiện độ chính xác khi vận hành.')}</div>
      </section>`;
  }
  function caseList(){
    return `<aside class="panel ai-cases"><div class="row between tabletop"><h2>Chọn sự cố</h2><small>${cases.length} trường hợp</small></div>
      ${cases.map(c=>`<button data-case-id="${safe(c.id)}" class="ai-case${key(c.id,current.id)}" aria-pressed="${c.id===current.id}">
        <span class="row between">${pill(kind[c.kind]||c.kind,c.kind==='synthetic'?'amber':'')}<small>${safe(sourceNames[c.source]||c.source)}</small></span>
        <strong>${safe(c.title)}</strong><small>${safe(times(c)||c.id)}</small></button>`).join('')}</aside>`;
  }
  function controls(c){
    const replay=c.kind==='synthetic';
    const modelHint=llm_ready?'Điều tra bằng AI sẽ gửi kết quả công cụ tới dịch vụ LLM.':'Để bật LLM, chạy <code>.\\scripts\\enable-demo-llm.ps1</code> tại thư mục dự án rồi tải lại.';
    return `<section class="panel ai-run">
      <div class="ai-pad"><div class="row ai-meta">${pill(kind[c.kind]||c.kind,replay?'amber':'mint')}<small>${safe(c.id)}</small></div>
      <h2>${safe(c.title)}</h2><p class="explain">${safe(c.description)}</p>
      <div class="tools">${replay?`<button class="action ai-primary" data-mode="replay">${icon('history')}Xem kết quả đã lưu</button>`:
        `<button class="action ${llm_ready?'':'ai-primary'}" data-mode="local">${icon('check')}Kiểm tra dữ liệu</button>
         <button class="action ${llm_ready?'ai-primary':''}" data-mode="llm" ${llm_ready?'':'disabled'}>${icon('inspect')}Điều tra bằng AI</button>`}</div></div>
      <div class="note">${replay?'Dữ liệu sự cố mô phỏng. Xem lại kết quả của LLM thật mà không gọi API.':modelHint}</div>
      </section>`;
  }
  function citation(e){
    const fields={
      bronze:'Giao dịch Bronze',silver:'Giao dịch Silver',late:'Lệnh trễ',
      removed_duplicates:'Lệnh trùng đã loại',missing_bronze_utc:'Phút thiếu ở Bronze (UTC)',
      candles:'Số nến Gold',trades:'Giao dịch trong nến',missing_minutes_utc:'Phút thiếu ở Gold (UTC)',
      alert_ids:'Mã cảnh báo',counts:'Số vi phạm theo phút',total:'Tổng vi phạm',
      tables:'Bảng dữ liệu',jobs:'Tiến trình',required:'Trường bắt buộc',trade_id_type:'Kiểu mã giao dịch',
      invalid_rate:'Tỷ lệ vi phạm',by_error:'Lỗi cấu trúc',message:'Thông điệp cảnh báo'
    };
    const path=Array.isArray(e.path)?e.path:[];
    const field=path.map(k=>Object.hasOwn(fields,k)?fields[k]:null).find(Boolean);
    const ref=[e.call_id,e.tool,path.join('.')].filter(Boolean).join(' · ');
    return `<div><small>${safe(ref)}</small><p>${field?'<b>'+safe(field)+'</b> · ':''}${safe(e.excerpt)}</p></div>`;
  }
  function finding(h,index){
    const evidence=h.evidence||[];
    const confidence=h.confidence==null?'':`<small>Mức tin cậy do model tự đánh giá · ${numeric(h.confidence*100,1)}%</small>`;
    return `<article class="panel ai-pad">
      <div class="row between ai-meta"><h2>${index?'Giả thuyết '+(index+1):'Kết quả phân tích'}</h2>
        ${h.verified&&evidence.length?pill('Đã đối chiếu trích dẫn','mint'):pill('Cần đối chiếu','amber')}</div>
      <div class="ai-diagnosis">${safe(h.root_cause)}</div>
      <div class="row ai-meta">${h.suspected_asset?`<code>${safe(h.suspected_asset)}</code>`:''}${h.fault_type?pill(h.fault_type):''}${confidence}</div>
      ${evidence.length?`<h3>Bằng chứng · ${evidence.length}</h3>
        <div class="ai-evidence">${evidence.map(citation).join('')}</div>`:''}
      ${h.suggested_remediation_text?`<h3>Đề xuất xử lý</h3><p class="ai-copy">${safe(h.suggested_remediation_text)}</p>
        <small>Cần kiểm tra trước khi áp dụng. Agent chỉ đọc dữ liệu.</small>`:''}</article>`;
  }
  function trail(title,rows,services){
    if(!rows?.length)return '';
    return `<section class="panel ai-pad"><div class="row between ai-meta"><h2>${title}</h2><small>${rows.filter(r=>r.status==='ok').length}/${rows.length} thành công</small></div>
      <ol class="ai-trail">${rows.map(r=>`<li class="${r.status==='ok'?'':'failed'}">
        <div class="row ai-meta"><strong>${safe(services?r.name:tools[r.tool]||r.tool)}</strong>
        <small>${services?'':safe(r.call_id)+' · '+safe(r.tool)}</small>${r.status==='ok'?'':pill('Cần kiểm tra','amber')}</div>
        <p class="explain">${safe(services?r.detail:r.summary)}</p>
      </li>`).join('')}</ol></section>`;
  }
  function report(r){
    const issue=r.status!=='completed';
    const failed=(r.actions||[]).filter(a=>a.status==='error').length;
    const stats=[
      r.llm_model&&r.mode!=='local'?r.llm_model:null,
      r.prompt_version||null,
      r.steps_taken==null?null:int(r.steps_taken)+' bước',
      r.elapsed_seconds==null?null:numeric(r.elapsed_seconds,2)+' giây',
      r.total_tokens?int(r.total_tokens)+' token':null
    ].filter(Boolean).map(safe).join('  ·  ');
    return `<section class="panel ai-report">
        <div class="row between ai-meta"><strong>${safe(modes[r.mode]||r.mode)}</strong>
        ${pill(status[r.status]||r.status,issue?'amber':'mint')}</div>
        ${stats?`<p class="explain">${stats}</p>`:''}
        ${(issue&&r.status!=='partial')||r.error?`<div role="alert" class="ai-error">${safe(r.error||(r.status==='rate_limited'?'Đợi hạn mức được cấp lại trước khi chạy tiếp.':'Kiểm tra các dịch vụ hoặc thử lại.'))}
          ${r.retry_after_s?`Thử lại sau ${int(r.retry_after_s)} giây.`:''}</div>`:''}
        ${failed?`<div class="ai-error">${int(failed)} lượt gọi công cụ gặp lỗi. Xem chi tiết ở các bước điều tra.</div>`:''}
        ${r.verification_errors?.length?`<div class="ai-error">${r.verification_errors.length} trích dẫn không khớp đã bị loại.</div>`:''}
      </section>
      ${(r.hypotheses||[]).map(finding).join('')}
      ${trail('Các bước điều tra',r.actions,false)}
      ${trail('Nguồn dữ liệu',r.sources,true)}`;
  }
  if(tab==='bench')return tabs+compare();
  if(!current)return tabs+`<div class="panel item"><h2>Chưa lấy được danh sách sự cố</h2>
    <p class="explain">Kiểm tra dịch vụ FastAPI rồi tải lại.</p><div class="tools"><button class="action" data-act="refresh">${icon('refresh')}Thử lại</button></div></div>`;
  return tabs+`<div class="ai-grid">${caseList()}<div class="stack">${controls(current)}${result?report(result):''}</div></div>`;
}

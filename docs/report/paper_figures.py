"""Rebuild paper graphics and the complete scenario appendix from committed data."""
from pathlib import Path
import csv
import json
import statistics
import matplotlib as mpl
mpl.use("Agg")
import matplotlib.pyplot as plt

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
FIG = HERE / 'plots'
FIG.mkdir(exist_ok=True)
mpl.rcParams.update({'font.size': 9, 'axes.spines.top': False, 'axes.spines.right': False,
                     'axes.spines.left': False, 'axes.spines.bottom': False, 'pdf.fonttype': 42,
                     'axes.axisbelow': True, 'axes.labelcolor': '#142c42', 'xtick.major.size': 0,
                     'ytick.major.size': 0, 'text.color': '#142c42', 'axes.grid': False})
NAVY, SEA, RED, GREY = '#234768', '#08796e', '#ac431d', '#dce4ed'


def save(fig, key):
    fig.savefig(FIG / (key+'.pdf'), bbox_inches='tight', pad_inches=0.035)
    plt.close(fig)


def chart(key, labels, left, right, names, limit, unit, width=4.35):
    fig, a = plt.subplots(figsize=(width, .345*len(labels)+.55))
    y = range(len(labels))
    for values, side, color, name in zip([left, right], [-.18, .18], [NAVY, SEA], names):
        bars = a.barh([i+side for i in y], values, height=.32, color=color, label=name)
        a.bar_label(bars, fmt='%g', padding=3, fontsize=8)
    a.set_yticks(y, labels)
    a.set_xlim(0, limit)
    a.set_xticks([])
    a.invert_yaxis()
    a.legend(loc='lower left', bbox_to_anchor=(0, 1), frameon=False, ncol=2, fontsize=8,
             borderaxespad=0, handlelength=1.1, columnspacing=1)
    a.set_xlabel(unit, fontsize=8)
    save(fig, key)


def evidence(name):
    return json.loads((ROOT/'docs/integration/real-data/evidence'/f'{name}.json').read_text('utf8'))


c1, c2, c3, spark = (evidence(k) for k in ['real-c1', 'real-c2', 'real-c3', 'spark-batch'])
assert len({d['snapshot_id'] for d in [c1, c2, c3, spark]}) == 1
t = spark['totals']
assert t['bronze'] - t['late'] - t['duplicates'] == t['silver'] == 123244647
assert t['spread'] == c1['paired_minutes'] == 100784
s = c1['market_sensitivity']
assert (s[3]['minutes'], s[3]['baseline'], s[3]['c1']) == (25, 23, 6)
chart('market', [str(z['threshold_bps'])+' bps' for z in s], [z['baseline'] for z in s],
      [z['c1'] for z in s], ['Từng sàn', 'Liên sàn'], 120, 'Số cặp tài sản và phút có cảnh báo')
d = c2['days']
assert [sum(r[k] for r in d) for k in ('official_count','matched','missing','extra','mismatch')] == [
    71872580, 47829104, 24043476, 0, 0]
fig, a = plt.subplots(figsize=(4.35, 2.35))
x = range(10)
a.grid(axis='y', color=GREY)
hits = [z['matched']/1e6 for z in d]
a.bar(x, hits, color=NAVY, label='Khớp')
a.bar(x, [z['missing']/1e6 for z in d], bottom=hits, color=RED, label='Thiếu')
a.set_xticks(x, [z['date'][-2:] for z in d])
a.set_yticks([0, 5, 10, 15])
a.set_ylabel('Triệu giao dịch')
a.set_xlabel('Tháng 11                         Tháng 12', fontsize=8)
a.axvline(3.5, color='#657584', ls='--', lw=.7)
a.legend(loc='upper left', frameon=False, fontsize=8)
save(fig, 'loss')
r = c3['rows']
assert [z['correct'] for z in r] == [7, 4, 5, 7, 5]
chart('rank', ['Heuristic', 'BARO', 'RCD', 'Hybrid', 'GPT-OSS'], [z['correct'] for z in r],
      [z['detection_gated_ac1']*8 for z in r], ['Đúng nguồn', 'Phát hiện và đúng nguồn'], 8,
      'Số ca thành công trong tám phép thử')
with (ROOT/'reports/sprint6/bench_all.csv').open(encoding='utf8') as f:
    rows = list(csv.DictReader(f))
assert len({r['scenario_id'] for r in rows}) == len(rows) == 132
ev = [r for r in rows if r['split'] == 'eval' and r['is_incident'] == 'True']
lags = sorted(int(float(r['mttd_seconds'])) for r in ev if r['detected'] == 'True')
assert (len(ev), len(lags), statistics.median(lags)) == (44, 43, 60)
fig, a = plt.subplots(figsize=(4.35, 1.95))
a.grid(axis='y', color=GREY)
x = sorted(set(lags))
counts = [lags.count(i) for i in x]+[1]
bars = a.bar([str(i)+' s' for i in x]+['Bỏ sót'], counts, color=[NAVY]*len(x)+[RED], width=.62)
a.bar_label(bars, padding=1, fontsize=8)
a.set_ylim(0, max(counts)*1.19)
a.set_ylabel('Số sự cố')
save(fig, 'delay')
with (ROOT/'reports/sprint8/scalability.csv').open(encoding='utf8') as f:
    scale = list(csv.DictReader(f))
fig, a = plt.subplots(figsize=(4.35, 2.3))
a.set_yscale('log')
a.grid(axis='y', color=GREY)
for col, name, color, marker in [('features_s','Tính đặc trưng',NAVY,'o'),('detectors_s','Phát hiện',SEA,'s')]:
    a.plot([z['symbols']+' mã' for z in scale], [float(z[col]) for z in scale], marker=marker,
           color=color, label=name)
a.set_ylim(.005, 1400)
a.legend(fontsize=8, frameon=False, ncol=2, loc='upper left')
a.set_yticks([.01,.1,1,10,100], ['0,01','0,1','1','10','100'])
a.set_ylabel('Giây, thang log')
save(fig, 'scale')

notes = {
    'FT01': ('Nguồn ngừng phát', 'Khi nguồn im lặng, quy tắc kiểm tra từng bản tin không còn đầu vào. Đồng hồ bên ngoài vẫn đo được tuổi của bản tin cuối. Cần phân biệt ngưỡng ba phút với thời điểm thị trường tạm nghỉ hoặc mã giao dịch thưa.'),
    'FT02': ('Mất một phần giao dịch', 'Một nguồn vẫn có thể phát bản tin đều trong lúc làm mất một nửa khối lượng. Kiểm tra số lượng theo phút là chỉ dấu sớm. Chỉ đối chiếu với tập ID độc lập mới xác định được những bản tin nào không có trong kho.'),
    'FT03': ('Nhân đôi bản tin', 'Một ID lặp đi lặp lại có thể làm tăng tổng khối lượng dù giá đóng cửa giữ nguyên. Cần ghi nhận lần lặp tại Bronze trước khi loại bản dư và kiểm tra tính duy nhất tại Silver. Đối soát tập ID sau khử trùng sẽ mất dấu lỗi này.'),
    'FT04': ('Phát lại lịch sử', 'Một gói cũ có thể tuân thủ lược đồ và vẫn mang giá hợp lý. Chênh lệch giữa thời gian sự kiện và thời gian nhận, cùng với thứ tự ID, giúp phân biệt gói phát lại với giao dịch vừa phát sinh.'),
    'FT05': ('Đến muộn hoặc sai thứ tự', 'Độ trễ thay đổi thứ tự quan sát trên đường truyền. Khi tái tạo nến, cần đối chiếu thời điểm sự kiện rồi xét ID để phân giải giao dịch cùng mốc thời gian. Đánh giá theo thời gian nhận trả lời câu hỏi khác.'),
    'FT06': ('Lệch đồng hồ', 'Dịch đồng hồ nhận có thể làm độ trễ đo được âm hoặc đẩy một giao dịch qua ranh giới phút. Đây là họ lỗi duy nhất có ca bỏ sót trong tập đánh giá cũ. Hai biến thể ở C3 cũng không phát sinh tín hiệu phát hiện mới đúng loại.'),
    'FT07': ('Thay đổi lược đồ', 'Việc thiếu hoặc đổi tên trường có thể làm bộ chuyển đổi mất dữ liệu trước khi tính các chỉ số thống kê. Cần kiểm tra tỷ lệ vi phạm hợp đồng tại đầu vào và lưu lý do cách ly để điều tra.'),
    'FT08': ('Sai kiểu hoặc độ chính xác', 'Ép một chuỗi giá thành số có thể che giấu lỗi kiểu hoặc làm mất phần thập phân. Cảnh báo cấu trúc cùng sai lệch giá sau chuẩn hóa cung cấp hai góc nhìn về cùng lỗi.'),
    'FT09': ('Sai đơn vị giá', 'Khi một sàn nhân giá lên một nghìn lần, giá trị vẫn là số dương hợp lệ. So sánh mức giá với sàn thứ hai giúp nhận diện sai đơn vị. Cần kiểm tra cả quy ước đồng định giá trước khi quy trách nhiệm cho một nguồn.'),
    'FT10': ('Giá lệch giữa hai nguồn', 'Một chuyển động riêng ở một sàn tạo chênh lệch lợi suất. Tín hiệu có ích để khoanh vùng nhưng thanh khoản, thời điểm đóng nến và chênh lệch USD so với USDT đều có thể tạo độ lệch tự nhiên.'),
    'FT12': ('Giá trị giá bị khuyết', 'Giá rỗng làm mất khả năng xác định giá cao nhất, thấp nhất và giá đóng cửa của phút. Điền số không sẽ tạo biến động giả. Nên lưu tỷ lệ bản ghi vi phạm cùng số bản ghi còn đủ điều kiện tổng hợp.'),
    'control': ('Cửa sổ đối chứng', 'Nhóm giữ nguyên bản ghi đã thu. Cảnh báo trong nhóm này được tính là báo giả theo quy ước của thí nghiệm. Một bất thường tự nhiên chưa có nhãn vẫn có thể xuất hiện. Số phút có báo giả và số cảnh báo có đơn vị khác nhau.')
}
pages = []
for idx, (code, (title, note)) in enumerate(notes.items(), 1):
    part = [r for r in rows if r['fault_type'].split('_')[0] == code]
    ctrl = code == 'control'
    assert len(part) == (22 if ctrl else 10)
    test = [r for r in part if r['split'] == 'eval']
    alarms = [int(r['alerts']) for r in part]
    matched = [int(r['matched_alerts']) for r in part]
    false = [int(r['false_alert_minutes']) for r in part]
    fig, axes = plt.subplots(1, 2, figsize=(9.1, 2.6 if ctrl else 3.2))
    for ax, nums, label, color in zip(axes, [alarms, false], ['Tổng số cảnh báo','Số phút theo nguồn có báo giả'], [NAVY, RED]):
        ax.set_title(label, fontsize=11)
        ax.grid(axis='y', color=GREY)
        ax.bar(range(len(part)), nums, color=color, width=.68)
        ax.set_ylim(0,max(nums+[1])*1.14)
        ax.set_xticks(range(len(part)), [r['scenario_id'][1:4] for r in part],
                      rotation=90 if ctrl else 0, fontsize=8.5)
        ax.yaxis.get_major_locator().set_params(integer=True)
        ax.axvline(len(part)-len(test)-.5, color='#52677c', ls='--', lw=1)
        ax.set_xlabel('Mã ca, lược tiền tố S')
    fig.tight_layout()
    save(fig, code)
    pages.append(r'\atlas{'+str(idx).zfill(2)+'}{'+('ĐC' if ctrl else code)+'}{'+title+'}{'+note+'}{'+code+'}')
    for r in part:
        sec = str(int(float(r['mttd_seconds']))) if r['mttd_seconds'] else '---'
        values = [r['scenario_id'][:4], 'Đánh giá' if r['split']=='eval' else 'Hiệu chỉnh',
                  r['source'].capitalize(), r['symbol'], r['affected_records'], r['alerts'],
                  r['matched_alerts'], r['false_alert_minutes'], sec]
        pages.append(' & '.join(values)+r'\\')
    if ctrl:
        count = sum(int(r['false_alert_minutes'])>0 for r in test)
        summary = f'{count}/{len(test)} cửa sổ đánh giá có báo giả. Thời gian phát hiện không áp dụng cho cửa sổ đối chứng.'
    else:
        dt = sorted(int(float(r['mttd_seconds'])) for r in test if r['mttd_seconds'])
        summary = (f'Phát hiện {len(dt)}/{len(test)} ca đánh giá. Trung vị {statistics.median(dt):g} giây, '
                   f'phân vị 95 theo hạng gần nhất {max(dt)} giây trên các ca phát hiện được. '
                   'Mỗi họ chỉ có tối đa bốn ca đánh giá nên phân vị này chính là giá trị lớn nhất.')
    pages.append(r'\endatlas{'+summary+'}')
(HERE/'annex-vi.tex').write_text('\n'.join(pages)+'\n', encoding='utf8')
print('Verified one snapshot, the C1/C2/C3 counts and 132 unique scenarios.')

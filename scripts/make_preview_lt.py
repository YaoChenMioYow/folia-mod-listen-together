# listen-together 预览图 (1280x720)，stdlib only，4x 超采样。
# 设计：午夜紫渐变底 + 双光晕；左侧黑胶唱片与音符弧线；右侧毛玻璃「一起听」
# 面板卡片（开房/加入两张卡、TCP/UDP 胶囊、成员 chip、活动日志条）。
# 无文字（缩略图下保持可读），纯几何图形。
import math
import struct
import sys
import zlib

SS = 4
W, H = 1280, 720
W2, H2 = W * SS, H * SS

BG_TOP = (13, 12, 21)
BG_BOTTOM = (24, 20, 42)
ACCENT = (139, 92, 246)      # violet
ACCENT2 = (56, 189, 248)     # sky
PRIMARY = (250, 250, 252)
DIM = (148, 148, 172)
CARD = (30, 28, 48)

canvas = [[0.0, 0.0, 0.0, 0.0] for _ in range(W2 * H2)]


def put(x, y, color, alpha):
    if 0 <= x < W2 and 0 <= y < H2:
        p = canvas[y * W2 + x]
        a = alpha
        p[0] = color[0] * a + p[0] * (1 - a)
        p[1] = color[1] * a + p[1] * (1 - a)
        p[2] = color[2] * a + p[2] * (1 - a)
        p[3] = min(1.0, p[3] + a)


def lerp(a, b, t):
    return tuple(a[i] + (b[i] - a[i]) * t for i in range(len(a)))


# ---------- 背景：竖向渐变 + 边缘压暗
for y in range(H2):
    row = lerp(BG_TOP, BG_BOTTOM, (y / (H2 - 1)) ** 0.9)
    for x in range(W2):
        vx = min(1.0, x / (0.16 * W2), (W2 - 1 - x) / (0.16 * W2))
        k = 0.55 + 0.45 * vx
        p = canvas[y * W2 + x]
        p[0] = row[0] * k
        p[1] = row[1] * k
        p[2] = row[2] * k
        p[3] = 1.0


def glow(cx, cy, r, color, strength):
    r2 = r * r
    x0, x1 = max(0, int(cx - r)), min(W2, int(cx + r))
    y0, y1 = max(0, int(cy - r)), min(H2, int(cy + r))
    for y in range(y0, y1):
        dy2 = (y - cy) ** 2
        rowoff = y * W2
        for x in range(x0, x1):
            dx2 = (x - cx) ** 2
            d2 = dx2 + dy2
            if d2 < r2:
                t = 1.0 - (d2 / r2) ** 0.5
                put(x, y, color, strength * t * t)


def filled_circle(cx, cy, r, color, alpha):
    x0, x1 = max(0, int(cx - r)), min(W2, int(cx + r) + 1)
    y0, y1 = max(0, int(cy - r)), min(H2, int(cy + r) + 1)
    for y in range(y0, y1):
        for x in range(x0, x1):
            d = math.hypot(x - cx, y - cy)
            a = alpha * max(0.0, min(1.0, (r - d) * SS)) if d > r - 1 else alpha
            if a > 0:
                put(x, y, color, a)


def ring(cx, cy, r_out, r_in, color, alpha):
    x0, x1 = max(0, int(cx - r_out)), min(W2, int(cx + r_out) + 1)
    y0, y1 = max(0, int(cy - r_out)), min(H2, int(cy + r_out) + 1)
    for y in range(y0, y1):
        for x in range(x0, x1):
            d = math.hypot(x - cx, y - cy)
            if r_in <= d <= r_out:
                edge = min(1.0, (r_out - d) * SS, (d - r_in) * SS)
                put(x, y, color, alpha * edge)


def rounded_rect(x0, y0, x1, y1, rad, color, alpha, border=None, border_alpha=0.0):
    for y in range(max(0, int(y0)), min(H2, int(y1) + 1)):
        for x in range(max(0, int(x0)), min(W2, int(x1) + 1)):
            # 到圆角矩形的带符号距离
            qx = max(x0 + rad - x, x - (x1 - rad), 0)
            qy = max(y0 + rad - y, y - (y1 - rad), 0)
            d = math.hypot(qx, qy)
            a_in = alpha * max(0.0, min(1.0, (rad - d) * SS + 1 if d < rad else 0.0))
            if d < rad:
                put(x, y, color, a_in)
            if border is not None and abs(d - rad) < 1.2 * SS:
                put(x, y, border, border_alpha * max(0.0, 1.0 - abs(d - rad) / (1.2 * SS)))


def line(x0, y0, x1, y1, w, color, alpha):
    steps = int(math.hypot(x1 - x0, y1 - y0) * SS) + 1
    for i in range(steps + 1):
        t = i / steps
        px = x0 + (x1 - x0) * t
        py = y0 + (y1 - y0) * t
        filled_circle(px, py, w / 2, color, alpha)


def capsule(x0, y, x1, h, color, alpha, active):
    rounded_rect(x0, y, x1, y + h, h / 2, color, alpha,
                 border=ACCENT if active else DIM, border_alpha=0.9 if active else 0.35)


# ---------- 光晕
glow(0.22 * W2, 0.62 * H2, 0.34 * W2, ACCENT, 0.20)
glow(0.78 * W2, 0.30 * H2, 0.30 * W2, ACCENT2, 0.10)

# ---------- 左侧黑胶唱片
vcx, vcy, vr = 0.235 * W2, 0.545 * H2, 0.155 * min(W2, H2 * 1.2)
ring(vcx, vcy, vr, vr - 3 * SS, PRIMARY, 0.9)                 # 外缘
for k in range(1, 7):                                          # 唱片纹
    rr = vr * (0.30 + 0.10 * k)
    ring(vcx, vcy, rr, rr - 1.2 * SS, DIM, 0.16)
filled_circle(vcx, vcy, vr * 0.26, ACCENT, 0.95)               # 曲目区
filled_circle(vcx, vcy, vr * 0.055, BG_TOP, 1.0)               # 中孔
# 唱片上高光弧
for i in range(int(0.5 * SS)):
    pass
ring(vcx, vcy, vr * 0.92, vr * 0.86, PRIMARY, 0.10)

# 唱片上方音符弧线（三点弧 + 尾迹）
arc_cx, arc_cy = vcx + vr * 0.1, vcy - vr * 1.25
for i in range(3):
    ang = math.pi * (0.15 + 0.22 * i)
    px = arc_cx + math.cos(ang) * vr * 0.9
    py = arc_cy + math.sin(-ang) * vr * 0.35
    filled_circle(px, py, (7 - 2 * i) * SS, PRIMARY if i == 0 else DIM, 0.9 - 0.25 * i)
line(arc_cx + math.cos(math.pi * 0.15) * vr * 0.9, arc_cy + math.sin(-math.pi * 0.15) * vr * 0.35,
     arc_cx + math.cos(math.pi * 0.59) * vr * 0.9, arc_cy + math.sin(-math.pi * 0.59) * vr * 0.35,
     1.5 * SS, DIM, 0.25)

# ---------- 右侧面板
px0, py0, px1, py1 = 0.545 * W2, 0.115 * H2, 0.925 * W2, 0.895 * H2
rounded_rect(px0, py0, px1, py1, 18 * SS, CARD, 0.88, border=DIM, border_alpha=0.30)
# 面板标题行：圆点 chip
filled_circle(px0 + 0.075 * (px1 - px0), py0 + 0.055 * (py1 - py0), 7 * SS, ACCENT, 0.95)
filled_circle(px0 + 0.115 * (px1 - px0), py0 + 0.055 * (py1 - py0), 7 * SS, DIM, 0.5)
filled_circle(px0 + 0.155 * (px1 - px0), py0 + 0.055 * (py1 - py0), 7 * SS, ACCENT2, 0.7)

cardx0, cardx1 = px0 + 0.055 * (px1 - px0), px1 - 0.055 * (px1 - px0)
cy = py0 + 0.105 * (py1 - py0)

# ── 卡片 1：开房
ch = 0.30 * (py1 - py0)
rounded_rect(cardx0, cy, cardx1, cy + ch, 12 * SS, PRIMARY, 0.055, border=DIM, border_alpha=0.30)
# 输入条
rounded_rect(cardx0 + 0.06 * (cardx1 - cardx0), cy + 0.30 * ch, cardx0 + 0.50 * (cardx1 - cardx0), cy + 0.44 * ch, 7 * SS, PRIMARY, 0.10)
# TCP/UDP 胶囊
capsule(cardx0 + 0.56 * (cardx1 - cardx0), cy + 0.295 * ch, cardx0 + 0.68 * (cardx1 - cardx0), 0.155 * ch, PRIMARY, 0.10, True)
capsule(cardx0 + 0.70 * (cardx1 - cardx0), cy + 0.295 * ch, cardx0 + 0.83 * (cardx1 - cardx0), 0.155 * ch, PRIMARY, 0.06, False)
# 主按钮（accent 实底胶囊）
rounded_rect(cardx0 + 0.06 * (cardx1 - cardx0), cy + 0.58 * ch, cardx0 + 0.42 * (cardx1 - cardx0), cy + 0.80 * ch, 0.11 * ch, ACCENT, 0.95)
rounded_rect(cardx0 + 0.50 * (cardx1 - cardx0), cy + 0.58 * ch, cardx0 + 0.94 * (cardx1 - cardx0), cy + 0.80 * ch, 0.11 * ch, PRIMARY, 0.08, border=ACCENT, border_alpha=0.75)
cy += ch + 0.045 * (py1 - py0)

# ── 卡片 2：加入
rounded_rect(cardx0, cy, cardx1, cy + ch, 12 * SS, PRIMARY, 0.055, border=DIM, border_alpha=0.30)
rounded_rect(cardx0 + 0.06 * (cardx1 - cardx0), cy + 0.30 * ch, cardx0 + 0.94 * (cardx1 - cardx0), cy + 0.44 * ch, 7 * SS, PRIMARY, 0.10)
rounded_rect(cardx0 + 0.06 * (cardx1 - cardx0), cy + 0.50 * ch, cardx0 + 0.42 * (cardx1 - cardx0), cy + 0.72 * ch, 0.11 * ch, ACCENT, 0.80)
rounded_rect(cardx0 + 0.50 * (cardx1 - cardx0), cy + 0.50 * ch, cardx0 + 0.94 * (cardx1 - cardx0), cy + 0.72 * ch, 0.11 * ch, PRIMARY, 0.08, border=DIM, border_alpha=0.5)
cy += ch + 0.045 * (py1 - py0)

# ── 成员 chip 行
chip_y = cy
cx_ = cardx0
for w, a, col in [(0.16, 0.9, ACCENT), (0.20, 0.5, ACCENT), (0.13, 0.5, ACCENT2)]:
    capsule(cx_, chip_y, cx_ + w * (cardx1 - cardx0), 0.10 * (py1 - py0), col, 0.16, True)
    cx_ += (w + 0.03) * (cardx1 - cardx0)

# ── 活动日志条（三行，宽度递减，末行带 accent 光标）——整体收进面板内
log_y0 = chip_y + 0.135 * (py1 - py0)
for i, frac in enumerate([0.82, 0.64, 0.38]):
    y = log_y0 + i * 0.058 * (py1 - py0)
    col = ACCENT if i == 2 else DIM
    rounded_rect(cardx0, y, cardx0 + frac * (cardx1 - cardx0), y + 0.030 * (py1 - py0), 0.015 * (py1 - py0), col, 0.55 if i == 2 else 0.30)

# ---------- 左下角双设备连线 motif（主机↔成员）
d1x, d2x, dy = 0.115 * W2, 0.335 * W2, 0.865 * H2
for dx in (d1x, d2x):
    rounded_rect(dx - 26 * SS, dy - 17 * SS, dx + 26 * SS, dy + 17 * SS, 5 * SS, PRIMARY, 0.10, border=PRIMARY, border_alpha=0.5)
# 中间链路：点-线-点
mx0, mx1 = d1x + 34 * SS, d2x - 34 * SS
line(mx0, dy, mx1, dy, 1.6 * SS, DIM, 0.5)
filled_circle((mx0 + mx1) / 2 - 22 * SS, dy, 4.5 * SS, ACCENT, 0.9)
filled_circle((mx0 + mx1) / 2 + 22 * SS, dy, 4.5 * SS, ACCENT2, 0.9)
filled_circle((mx0 + mx1) / 2, dy, 3.5 * SS, PRIMARY, 0.7)

# ---------- 下采样 + PNG 编码
raw = bytearray()
for y in range(H):
    raw.append(0)
    for x in range(W):
        r_ = g_ = b_ = 0.0
        for sy in range(SS):
            for sx in range(SS):
                p = canvas[(y * SS + sy) * W2 + (x * SS + sx)]
                a = p[3]
                r_ += p[0] * a
                g_ += p[1] * a
                b_ += p[2] * a
        r_ /= SS * SS
        g_ /= SS * SS
        b_ /= SS * SS
        raw.extend((int(max(0, min(255, r_))), int(max(0, min(255, g_))), int(max(0, min(255, b_)))))


def chunk(tag, data):
    out = struct.pack('>I', len(data)) + tag + data
    out += struct.pack('>I', zlib.crc32(tag + data) & 0xFFFFFFFF)
    return out


png = bytearray(b'\x89PNG\r\n\x1a\n')
png += chunk(b'IHDR', struct.pack('>IIBBBBB', W, H, 8, 2, 0, 0, 0))
png += chunk(b'IDAT', zlib.compress(bytes(raw), 9))
png += chunk(b'IEND', b'')

out_path = sys.argv[1] if len(sys.argv) > 1 else 'preview.png'
with open(out_path, 'wb') as fh:
    fh.write(bytes(png))
print('wrote', out_path, len(png), 'bytes', f'({len(png) / 1024:.0f} KB)')

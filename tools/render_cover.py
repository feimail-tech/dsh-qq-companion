"""Render the fictional chat cover with Pillow and a supplied CJK font."""
import argparse
from pathlib import Path
from math import sin
from PIL import Image, ImageDraw, ImageFont

S = 2
W, H = 1440, 900
ap = argparse.ArgumentParser()
ap.add_argument('font', help='CJK font file')
font = ap.parse_args().font
im = Image.new('RGB', (W*S, H*S))
d = ImageDraw.Draw(im)
ink, mint, paper, gold = '#102947', '#70f4d9', '#f5fcff', '#ffdb81'


def xy(coords):
    return tuple(round(n*S) for n in coords)


def label(x, y, value, size, color):
    d.text(xy((x, y)), value, font=ImageFont.truetype(font, size*S), fill=color, anchor='lm')


def pill(x, y, w, h, r, color):
    d.rounded_rectangle(xy((x, y, x+w, y+h)), radius=r*S, fill=color)


def oval(x, y, w, h, color):
    d.ellipse(xy((x-w, y-h, x+w, y+h)), fill=color)


def whale(x, y, s):
    def e(a, b, w, h, c):
        oval(x+a*s, y+b*s, w*s, h*s, c)
    e(82, -14, 34, 20, mint)
    e(88, -36, 12, 25, mint)
    e(111, -24, 24, 11, mint)
    e(0, 0, 87, 62, mint)
    e(-7, 29, 73, 34, paper)
    e(26, 25, 25, 12, '#39cfc5')
    e(-45, -10, 6, 8, ink)
    e(-15, -10, 6, 8, ink)
    e(-58, 3, 8, 4, '#ff937f')
    e(-4, 3, 8, 4, '#ff937f')
    d.arc(xy((x-39*s, y-8*s, x-22*s, y+6*s)), 5, 175, fill=ink, width=max(2, round(3*S*s)))
    e(-15, -80, 4, 9, mint)
    e(0, -93, 5, 7, mint)
    e(-30, -95, 5, 6, mint)


for y in range(H*S):
    t = y/(H*S)
    d.line((0, y, W*S, y), fill=(12, int(27+37*t), int(57+40*t)))
for i, color in enumerate(['#144d6c', '#12627b', '#138293']):
    points = [xy((x, 796+i*46+34*sin(x/123+i*1.4))) for x in range(0, W+1, 4)]
    d.polygon(points+[xy((W, H)), xy((0, H))], fill=color)
for x, y, r in [(835, 72, 6), (935, 142, 4), (1311, 82, 7), (1025, 685, 8),
                (1143, 615, 4), (1262, 544, 11), (1322, 469, 5), (884, 244, 9)]:
    d.ellipse(xy((x-r, y-r, x+r, y+r)), outline='#56acbc', width=2*S)
for x, y, r in [(953, 259, 15), (1234, 646, 18), (752, 185, 11), (1323, 713, 9)]:
    d.polygon([xy((x+a*r, y+b*r)) for a, b in [(0,-1),(.2,-.2),(.8,0),(.2,.2),(0,1),(-.2,.2),(-.8,0),(-.2,-.2)]], fill=gold)
label(92, 86, 'DSH   /   QQ COMPANION', 28, mint)
label(86, 183, '群聊里的大肥鱼', 84, paper)
label(92, 277, '独立群会话    /    群友记忆    /    多模态互动', 31, '#b3d8e9')
whale(1102, 275, 2.05)
pill(88, 365, 880, 368, 40, '#112944')
oval(167, 467, 43, 43, gold)
oval(167, 467, 25, 25, '#ff995e')
oval(175, 459, 22, 23, gold)
label(238, 416, '月牙饼', 23, '#b3d8e9')
pill(236, 444, 533, 80, 24, paper)
label(265, 483, '大肥鱼，还记得我们的小船叫啥吗？', 29, ink)
whale(162, 631, .41)
label(238, 577, '大肥鱼', 23, mint)
pill(236, 604, 639, 80, 24, mint)
label(265, 643, '记得呀，叫「不沉号」。上次还捞了我三回。', 29, ink)
label(1113, 810, '示例对话   /   v0.3.0', 23, paper)
im.resize((W, H), Image.Resampling.LANCZOS).save(
    Path(__file__).resolve().parents[1]/'bridge/assets/market-cover.jpg',
    quality=95, subsampling=0, optimize=True)

"""pipeline/tracker.py"""
from __future__ import annotations
import math
from dataclasses import dataclass, field
import numpy as np


@dataclass
class Track:
    track_id: int; bbox: np.ndarray; score: float
    created_frame: int; last_frame: int
    state: str = "tentative"; age: int = 0; hit_streak: int = 0
    _history: list[tuple[float,float]] = field(default_factory=list)

    @property
    def cx(self): return float((self.bbox[0]+self.bbox[2])/2)
    @property
    def cy(self): return float((self.bbox[1]+self.bbox[3])/2)

    @property
    def velocity(self):
        if len(self._history)<2: return 0.,0.
        n=min(5,len(self._history))
        return (self._history[-1][0]-self._history[-n][0])/n, (self._history[-1][1]-self._history[-n][1])/n

    @property
    def speed_px_s(self):
        vx,vy=self.velocity; return math.hypot(vx,vy)*25

    @property
    def direction_deg(self):
        vx,vy=self.velocity
        return math.degrees(math.atan2(-vy,vx))%360 if (vx or vy) else 0.

    def update(self, bbox, score, frame):
        self.bbox=bbox; self.score=score; self.last_frame=frame
        self.age=0; self.hit_streak+=1
        self._history.append((self.cx,self.cy))
        if len(self._history)>30: self._history.pop(0)
        if self.hit_streak>=3: self.state="confirmed"

    def mark_lost(self):
        self.age+=1; self.hit_streak=0
        if self.age>1: self.state="lost"


def _iou(a,b):
    xi1,yi1=max(a[0],b[0]),max(a[1],b[1]); xi2,yi2=min(a[2],b[2]),min(a[3],b[3])
    inter=max(0,xi2-xi1)*max(0,yi2-yi1)
    if inter==0: return 0.
    return inter/((a[2]-a[0])*(a[3]-a[1])+(b[2]-b[0])*(b[3]-b[1])-inter)


def _iou_mat(dets,tracks):
    m=np.zeros((len(dets),len(tracks)),np.float32)
    for i,d in enumerate(dets):
        for j,t in enumerate(tracks): m[i,j]=_iou(d,t.bbox)
    return m


def _hungarian(cost,thresh):
    try:
        from scipy.optimize import linear_sum_assignment
        ri,ci=linear_sum_assignment(-cost)
    except ImportError:
        return [],[],[]
    matched,ud,ut=[],set(),set()
    for r,c in zip(ri,ci):
        if cost[r,c]>=thresh: matched.append((int(r),int(c))); ud.add(r); ut.add(c)
    return matched,[i for i in range(cost.shape[0]) if i not in ud],[j for j in range(cost.shape[1]) if j not in ut]


class ByteTracker:
    def __init__(self,high=.60,low=.10,new=.70,match=.80,max_age=25):
        self.high=high; self.low=low; self.new=new; self.match=match; self.max_age=max_age
        self._tracks=[]; self._next=1; self._frame=0

    @property
    def confirmed(self): return [t for t in self._tracks if t.state=="confirmed"]

    def update(self,dets:np.ndarray)->list[Track]:
        self._frame+=1
        if not len(dets):
            for t in self._tracks: t.mark_lost()
            self._tracks=[t for t in self._tracks if t.age<=self.max_age]
            return self.confirmed
        bboxes,scores=dets[:,:4],dets[:,4]
        hi=scores>=self.high; lo=(scores>=self.low)&~hi
        # Stage 1: high-conf dets vs (confirmed + tentative) tracks
        active=[t for t in self._tracks if t.state in ("confirmed","tentative")]
        lost  =[t for t in self._tracks if t.state=="lost"]
        m1,uh,ua=[],list(range(int(hi.sum()))),list(range(len(active)))
        hb,hs=bboxes[hi],scores[hi]
        if len(hb) and len(active):
            iou=_iou_mat(hb,active); m1,uh,ua=_hungarian(iou,self.match)
        for di,ti in m1: active[ti].update(hb[di],hs[di],self._frame)
        # Stage 2: low-conf dets vs lost + unmatched active
        pool=lost+[active[i] for i in ua]
        lb,ls=bboxes[lo],scores[lo]
        if len(lb) and len(pool):
            iou2=_iou_mat(lb,pool); m2,_,_=_hungarian(iou2,.5)
            for di,ti in m2: pool[ti].update(lb[di],ls[di],self._frame)
        # Init new tracks from unmatched high-conf dets
        matched_hi={di for di,_ in m1}
        for i in uh:
            if i not in matched_hi and hs[i]>=self.new:
                t=Track(self._next,hb[i],hs[i],self._frame,self._frame)
                t._history.append((t.cx,t.cy)); self._tracks.append(t); self._next+=1
        # Age unmatched tracks
        unmatched_active={active[i] for i in ua}
        for t in unmatched_active: t.mark_lost()
        self._tracks=[t for t in self._tracks if t.age<=self.max_age]
        return self.confirmed


class HeatmapAccumulator:
    def __init__(self,rows=32,cols=32,fw=1280,fh=640):
        self.rows=rows; self.cols=cols; self.fw=fw; self.fh=fh
        self._g=np.zeros((rows,cols),np.int32)
    def add(self,x,y):
        r=min(int(y/self.fh*self.rows),self.rows-1)
        c=min(int(x/self.fw*self.cols),self.cols-1)
        self._g[r,c]+=1
    def flat(self)->list[int]: return self._g.flatten().tolist()
    def reset(self): self._g[:]=0
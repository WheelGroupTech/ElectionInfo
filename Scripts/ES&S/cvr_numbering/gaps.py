import sys,glob,os
for f in sorted(glob.glob('cvr/*.tsv')):
    nums=[int(l.split('\t',1)[0]) for l in open(f,encoding='utf-8')]
    s=sorted(nums); dup=len(s)-len(set(s))
    inv=sum(1 for a,b in zip(nums,nums[1:]) if b<a)
    gaps=[]; 
    for a,b in zip(s,s[1:]):
        if b-a>1: gaps.append((a+1,b-1))
    miss=sum(b-a+1 for a,b in gaps)
    sizes={}
    for a,b in gaps: sizes[b-a+1]=sizes.get(b-a+1,0)+1
    print(f"{os.path.basename(f):18} rows={len(s):7} min={s[0]} max={s[-1]} dup={dup} fileorder_inversions={inv} gaps={len(gaps)} missing={miss} sizes={dict(sorted(sizes.items())[:15])}{'...' if len(sizes)>15 else ''}")

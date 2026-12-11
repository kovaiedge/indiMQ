{
const $ = s => document.querySelector(s), $$ = s => [...document.querySelectorAll(s)];
/* ---- menus: dropdowns open on click (and hover on wide screens), close on outside click or Escape */
const dds = $$('.dd');
const closeAll = except => dds.forEach(d => { if (d !== except) { d.classList.remove('open'); d.firstElementChild.setAttribute('aria-expanded', 'false'); } });
dds.forEach(d => {
  const b = d.firstElementChild;
  b.onclick = e => { e.stopPropagation(); const o = !d.classList.contains('open'); closeAll(d); d.classList.toggle('open', o); b.setAttribute('aria-expanded', String(o)); };
  let t; d.onmouseenter = () => { if (matchMedia('(hover:hover)').matches) { clearTimeout(t); closeAll(d); d.classList.add('open'); b.setAttribute('aria-expanded', 'true'); } };
  d.onmouseleave = () => { if (matchMedia('(hover:hover)').matches) t = setTimeout(() => { d.classList.remove('open'); b.setAttribute('aria-expanded', 'false'); }, 160); };
  d.querySelectorAll('.panel a').forEach(a => a.addEventListener('click', () => closeAll()));
});
addEventListener('click', () => closeAll());
const mob = $('#mob'), bg = $('#burger');
const setMob = o => { if (o) mob.style.top = $('.nav').getBoundingClientRect().bottom + 'px'; mob.classList.toggle('open', o); bg.setAttribute('aria-expanded', String(o)); bg.setAttribute('aria-label', o ? 'Close menu' : 'Open menu'); document.body.style.overflow = o ? 'hidden' : ''; };
bg.onclick = e => { e.stopPropagation(); setMob(!mob.classList.contains('open')); };
mob.querySelectorAll('a').forEach(a => a.addEventListener('click', () => setMob(false)));
addEventListener('keydown', e => { if (e.key === 'Escape') { closeAll(); setMob(false); } });
// mark the current page in the menus
const here = location.pathname.replace(/\/$/, '/index.html');
$$('.panel a, .mob a, .menu > a').forEach(a => { const u = new URL(a.href, location.href); if (!u.hash && u.pathname === here) a.setAttribute('aria-current', 'page'); });
}
{const I={system:'<svg viewBox="0 0 24 24"><rect x="3" y="4" width="18" height="12" rx="2"/><path d="M8 20h8M12 16v4"/></svg>',light:'<svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/></svg>',dark:'<svg viewBox="0 0 24 24"><path d="M20 14.5A8 8 0 0 1 9.5 4a8 8 0 1 0 10.5 10.5z"/></svg>'},T=['system','light','dark'];
const cur=()=>{try{return localStorage.getItem('indimq.theme')||'system'}catch(e){return 'system'}};
const set=t=>{if(t==='system')delete document.documentElement.dataset.theme;else document.documentElement.dataset.theme=t;try{localStorage.setItem('indimq.theme',t)}catch(e){}const b=document.getElementById('theme');b.innerHTML=I[t];b.title='Theme: '+t;b.setAttribute('aria-label','Theme: '+t)};
set(cur());document.getElementById('theme').onclick=()=>set(T[(T.indexOf(cur())+1)%3]);}

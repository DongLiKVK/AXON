(function () {
  'use strict';

  var DEFAULT_TOPICS = [
    { name: '成本与交付', shade: '#2563eb', tint: 'rgba(37, 99, 235, 0.12)' },
    { name: '派工与协作', shade: '#0891b2', tint: 'rgba(8, 145, 178, 0.12)' },
    { name: '产品与架构', shade: '#7c3aed', tint: 'rgba(124, 58, 237, 0.12)' },
    { name: '实验证据', shade: '#059669', tint: 'rgba(5, 150, 105, 0.12)' },
    { name: '自举与边界', shade: '#d97706', tint: 'rgba(217, 119, 6, 0.12)' },
    { name: '体验与记忆', shade: '#db2777', tint: 'rgba(219, 39, 119, 0.12)' }
  ];

  var PROOF_TONES = [
    { shade: '#059669', tint: 'rgba(5, 150, 105, 0.12)' },
    { shade: '#2563eb', tint: 'rgba(37, 99, 235, 0.12)' },
    { shade: '#7c3aed', tint: 'rgba(124, 58, 237, 0.12)' },
    { shade: '#d97706', tint: 'rgba(217, 119, 6, 0.12)' },
    { shade: '#0891b2', tint: 'rgba(8, 145, 178, 0.12)' },
    { shade: '#db2777', tint: 'rgba(219, 39, 119, 0.12)' }
  ];

  var STATUS_TONE = {
    '已完成': 'ok',
    '已关联': 'ok',
    '进行中': 'info',
    '待验证': 'warn',
    '待补录': 'warn',
    '已暂停': 'muted',
    '已回滚': 'muted',
    '受阻': 'err',
    '失败': 'err'
  };

  var ui = {
    rendered: false,
    subtab: 'iterations',
    trackScope: 'all',
    // Iterations subview state
    iterSearch: '',
    iterStatus: '',
    iterActor: '',
    iterLimit: 20,
    openIds: new Set(),
    userToggled: false,
    lastStatusKey: '',
    lastActorKey: '',
    // Ideas subview state
    ideaTopic: '',
    ideaDay: '',
    ideaSearch: '',
    purposeTab: 'turns',
    // Savings calculator state
    calc: {
      subMonthly: 200,
      tasksPerMonth: 120,
      freePoolPct: 75,
      paidUnitCost: 0.35,
      fxRate: 7.2
    },
    // Observers & animation frame handles
    veinRaf: 0,
    resizeObserver: null,
    intersectionObserver: null,
    windowResizeBound: false,
    twigLookup: new Map(),
    ideaLookup: new Map()
  };

  function safeEsc(val) {
    if (typeof esc === 'function') return esc(val == null ? '' : String(val));
    return String(val == null ? '' : val)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function safePut(target, html) {
    if (!target) return;
    var el = (typeof target === 'string') ? document.querySelector(target) : target;
    if (el) el.innerHTML = html;
  }

  function safeFmtStamp(ts) {
    if (!ts) return '';
    if (typeof fmtStamp === 'function') return fmtStamp(ts);
    return String(ts).replace('T', ' ').slice(0, 19);
  }

  function safeOpenModal(title, bodyHtml) {
    if (typeof openModal === 'function') {
      openModal(title, bodyHtml);
    }
  }

  function getTabRoot() {
    if (typeof $ === 'function') {
      return $('#tab-journal') || document.getElementById('tab-journal');
    }
    return document.getElementById('tab-journal');
  }

  function getIterations() {
    var list = (typeof state !== 'undefined' && state && Array.isArray(state.iterations))
      ? state.iterations
      : [];
    return list;
  }

  function getIdeasRoot() {
    return (typeof APP !== 'undefined' && APP && APP.ideas) ? APP.ideas : {};
  }

  function timeMs(ts) {
    if (!ts) return 0;
    var n = Date.parse(ts);
    return Number.isNaN(n) ? 0 : n;
  }

  function groupIterations(events) {
    var map = new Map();
    for (var i = 0; i < events.length; i++) {
      var ev = events[i];
      if (!ev || !ev.id) continue;
      var bucket = map.get(ev.id);
      if (!bucket) {
        bucket = { id: ev.id, events: [] };
        map.set(ev.id, bucket);
      }
      bucket.events.push(ev);
    }

    var buckets = [];
    map.forEach(function (bucket) {
      bucket.events.sort(function (a, b) {
        var diff = timeMs(a.time) - timeMs(b.time);
        if (diff !== 0) return diff;
        return String(a.time || '').localeCompare(String(b.time || ''));
      });
      var first = bucket.events[0];
      var latest = bucket.events[bucket.events.length - 1];
      bucket.first = first;
      bucket.latest = latest;
      bucket.latestMs = timeMs(latest.time);
      bucket.title = latest.title || first.title || bucket.id;
      bucket.area = latest.area || first.area || '';
      bucket.status = latest.status || '';
      bucket.actor = latest.actor || first.actor || '未知';
      bucket.actors = [];
      bucket.statuses = [];
      var actorSet = new Set();
      var statusSet = new Set();
      for (var j = 0; j < bucket.events.length; j++) {
        var e = bucket.events[j];
        var a = (e.actor || '').trim() || '未知';
        actorSet.add(a);
        if (e.status) statusSet.add(e.status);
      }
      actorSet.forEach(function (a) { bucket.actors.push(a); });
      statusSet.forEach(function (s) { bucket.statuses.push(s); });
      buckets.push(bucket);
      var sampleEv = bucket.latest || bucket.first;
      bucket.track = typeof classifyIterationTrack === 'function' ? classifyIterationTrack(sampleEv) : 'engine';
    });

    buckets.sort(function (a, b) {
      var diff = b.latestMs - a.latestMs;
      if (diff !== 0) return diff;
      return String(b.latest.time || '').localeCompare(String(a.latest.time || ''));
    });

    return buckets;
  }

  function statusBadgeHtml(status) {
    var tone = STATUS_TONE[status] || 'muted';
    return '<span class="badge tone-' + tone + '">' + safeEsc(status || '未知') + '</span>';
  }

  function formatScanStatus(scan) {
    if (!scan) return '';
    if (typeof scan === 'string') return scan.trim();
    if (typeof scan !== 'object') return String(scan);
    var parts = [];
    if (scan.status) parts.push(String(scan.status));
    if (scan.message || scan.summary) parts.push(String(scan.message || scan.summary));
    if (typeof scan.pending === 'number' && scan.pending > 0) {
      parts.push('待补录 ' + scan.pending);
    } else if (typeof scan.count === 'number') {
      parts.push(scan.count + ' 条');
    }
    var stamp = scan.time || scan.at || scan.scannedAt || scan.updatedAt;
    if (stamp) parts.push(safeFmtStamp(stamp));
    if (!parts.length && scan.ok === true) parts.push('实时同步正常');
    if (!parts.length && scan.error) parts.push('扫描异常：' + scan.error);
    return parts.join(' · ');
  }

  function parseDynamicIdeasFromIterations(events) {
    var found = [];
    for (var i = 0; i < events.length; i++) {
      var ev = events[i];
      if (!ev || typeof ev.ref !== 'string') continue;
      var rawRef = ev.ref.trim();
      if (!rawRef) continue;
      // Support refs starting with 想法｜... or 想法|... (also handle multi-line refs where a line starts with 想法｜)
      var segments = rawRef.split(/\r?\n/);
      for (var s = 0; s < segments.length; s++) {
        var seg = segments[s].trim();
        if (!/^想法[｜|]/.test(seg)) continue;
        var parts = seg.split(/[｜|]/);
        var topic = (parts[1] || '').trim() || '产品与架构';
        var sentence = parts.slice(2).join('｜').replace(/\s*·\s*(?:file|git|run):[\s\S]*$/, '').trim();
        if (!sentence) continue;
        var day = typeof ev.time === 'string' && ev.time.length >= 10 ? ev.time.slice(0, 10) : '';
        found.push({
          id: 'live-idea-' + ev.id + '-' + i + '-' + s,
          at: ev.time || '',
          day: day,
          topic: topic,
          kind: '迭代续记',
          title: ev.title || sentence.slice(0, 36),
          quote: sentence,
          detail: ev.change || ev.check || '',
          source: '迭代流水 · ' + ((ev.actor || '').trim() || '未知') + ' · ' + ev.id,
          isLiveIdea: true,
          eventId: ev.id
        });
      }
    }
    return found;
  }

  function getMergedJournal() {
    var ideas = getIdeasRoot();
    var staticList = Array.isArray(ideas.journal) ? ideas.journal : [];
    var dynamicList = parseDynamicIdeasFromIterations(getIterations());
    var seen = new Set();
    var merged = [];

    for (var i = 0; i < staticList.length; i++) {
      var rawItem = staticList[i];
      if (!rawItem) continue;
      var derivedTopic = rawItem.topic ||
        (typeof rawItem.g === 'number' && DEFAULT_TOPICS[rawItem.g] ? DEFAULT_TOPICS[rawItem.g].name : '产品与架构');
      var derivedDay = rawItem.day ||
        (typeof rawItem.at === 'string' && rawItem.at.length >= 10 ? rawItem.at.slice(0, 10) : '');
      var derivedKind = rawItem.kind || rawItem.type || '';
      var item = {
        id: rawItem.id,
        at: rawItem.at || '',
        day: derivedDay,
        topic: derivedTopic,
        kind: derivedKind,
        title: rawItem.title || '',
        quote: rawItem.quote || '',
        detail: rawItem.detail || '',
        source: rawItem.source ? (rawItem.source + (rawItem.local ? ' · 本地记录' : '')) : '',
        isLiveIdea: false
      };
      var key = (item.day || '') + '::' + (item.topic || '') + '::' + (item.quote || item.title || '');
      seen.add(key);
      merged.push(item);
    }

    for (var j = 0; j < dynamicList.length; j++) {
      var dyn = dynamicList[j];
      var dkey = (dyn.day || '') + '::' + (dyn.topic || '') + '::' + (dyn.quote || dyn.title || '');
      if (seen.has(dkey)) continue;
      seen.add(dkey);
      merged.push(dyn);
    }

    return merged;
  }

  function normalizeDays(rawDays, journalItems) {
    var list = [];
    var seenDays = new Set();
    if (Array.isArray(rawDays)) {
      for (var i = 0; i < rawDays.length; i++) {
        var entry = rawDays[i];
        var d;
        if (Array.isArray(entry)) {
          d = {
            date: String(entry[0] || ''),
            title: String(entry[1] || ''),
            summary: String(entry[2] || ''),
            question: String(entry[3] || '')
          };
        } else if (entry && typeof entry === 'object') {
          d = {
            date: String(entry.date || entry.day || ''),
            title: String(entry.title || ''),
            summary: String(entry.summary || entry.desc || ''),
            question: String(entry.question || entry.q || '')
          };
        }
        if (d && d.date) {
          seenDays.add(d.date);
          list.push(d);
        }
      }
    }

    // Add any new dates from dynamic iteration ideas that aren't in static days
    for (var j = 0; j < journalItems.length; j++) {
      var item = journalItems[j];
      if (item && item.isLiveIdea && item.day && !seenDays.has(item.day)) {
        seenDays.add(item.day);
        list.push({
          date: item.day,
          title: '实时续记',
          summary: '来自迭代流水的动态想法续记。',
          question: '',
          isLiveDay: true
        });
      }
    }

    return list;
  }

  function normalizeProto(rawProto) {
    if (!Array.isArray(rawProto)) return [];
    var out = [];
    for (var i = 0; i < rawProto.length; i++) {
      var p = rawProto[i];
      if (!p) continue;
      if (Array.isArray(p)) {
        out.push({
          id: 'proto-' + i,
          topic: String(p[0] || ''),
          title: String(p[1] || p[0] || ''),
          detail: String(p[2] || ''),
          quote: String(p[3] || ''),
          source: String(p[4] || '原型节点'),
          kind: '原型节点'
        });
      } else if (typeof p === 'object') {
        out.push({
          id: String(p.id || ('proto-' + i)),
          topic: String(p.topic || p.branch || p.group || ''),
          title: String(p.title || p.name || p.label || p.text || ''),
          quote: String(p.quote || ''),
          detail: String(p.detail || p.summary || p.desc || ''),
          source: String(p.source || '原型节点'),
          day: String(p.day || p.date || ''),
          at: String(p.at || p.time || ''),
          kind: String(p.kind || '原型节点')
        });
      }
    }
    return out;
  }

  function normalizeTopics(rawTopics, journalItems, protoItems) {
    var list = [];

    if (Array.isArray(rawTopics) && rawTopics.length) {
      for (var i = 0; i < rawTopics.length; i++) {
        var t = rawTopics[i];
        var fallback = DEFAULT_TOPICS[i % DEFAULT_TOPICS.length];
        if (typeof t === 'string') {
          list.push({
            id: t,
            name: t,
            shade: fallback.shade,
            tint: fallback.tint,
            desc: '',
            twigs: []
          });
        } else if (Array.isArray(t)) {
          // Handle [name, shade, tint, desc?] or [id, name, shade, tint?]
          var looksColor1 = typeof t[1] === 'string' && (/^#|^rgb|^hsl|^var\(/.test(t[1]));
          var name = looksColor1 ? String(t[0] || fallback.name) : String(t[1] || t[0] || fallback.name);
          var shade = looksColor1 ? t[1] : (typeof t[2] === 'string' && /^#|^rgb|^hsl|^var\(/.test(t[2]) ? t[2] : fallback.shade);
          var tint = looksColor1 ? (t[2] || fallback.tint) : (t[3] || fallback.tint);
          var desc = looksColor1 ? String(t[3] || '') : String(t[4] || '');
          list.push({
            id: String(t[0] || name),
            name: name,
            shade: shade || fallback.shade,
            tint: tint || fallback.tint,
            desc: desc,
            twigs: []
          });
        } else if (t && typeof t === 'object') {
          var tName = String(t.name || t.title || t.label || t.id || fallback.name);
          var rawTwigs = t.twigs || t.children || t.nodes || t.items || [];
          var normTwigs = [];
          if (Array.isArray(rawTwigs)) {
            for (var k = 0; k < rawTwigs.length; k++) {
              var tw = rawTwigs[k];
              if (typeof tw === 'string') {
                normTwigs.push({ id: tName + '-tw-' + k, topic: tName, title: tw, kind: '分支节点' });
              } else if (tw && typeof tw === 'object') {
                normTwigs.push({
                  id: String(tw.id || (tName + '-tw-' + k)),
                  topic: String(tw.topic || tName),
                  title: String(tw.title || tw.name || tw.label || ''),
                  quote: String(tw.quote || ''),
                  detail: String(tw.detail || tw.summary || tw.desc || ''),
                  source: String(tw.source || ''),
                  day: String(tw.day || tw.date || ''),
                  at: String(tw.at || tw.time || ''),
                  kind: String(tw.kind || '分支节点')
                });
              }
            }
          }
          list.push({
            id: String(t.id || t.key || tName),
            name: tName,
            shade: t.shade || t.color || t.accent || fallback.shade,
            tint: t.tint || t.bg || t.soft || fallback.tint,
            desc: String(t.desc || t.summary || t.subtitle || ''),
            twigs: normTwigs
          });
        }
      }
    } else if (rawTopics && typeof rawTopics === 'object') {
      var keys = Object.keys(rawTopics);
      for (var m = 0; m < keys.length; m++) {
        var key = keys[m];
        var val = rawTopics[key];
        var fb = DEFAULT_TOPICS[m % DEFAULT_TOPICS.length];
        if (typeof val === 'string') {
          list.push({ id: key, name: key, shade: val, tint: fb.tint, desc: '', twigs: [] });
        } else if (Array.isArray(val)) {
          list.push({
            id: key,
            name: key,
            shade: val[0] || fb.shade,
            tint: val[1] || fb.tint,
            desc: String(val[2] || ''),
            twigs: []
          });
        } else if (val && typeof val === 'object') {
          list.push({
            id: String(val.id || key),
            name: String(val.name || val.title || val.label || key),
            shade: val.shade || val.color || val.accent || fb.shade,
            tint: val.tint || val.bg || val.soft || fb.tint,
            desc: String(val.desc || val.summary || ''),
            twigs: Array.isArray(val.twigs || val.items) ? (val.twigs || val.items) : []
          });
        }
      }
    }

    if (!list.length) {
      for (var d = 0; d < DEFAULT_TOPICS.length; d++) {
        list.push({
          id: DEFAULT_TOPICS[d].name,
          name: DEFAULT_TOPICS[d].name,
          shade: DEFAULT_TOPICS[d].shade,
          tint: DEFAULT_TOPICS[d].tint,
          desc: '',
          twigs: []
        });
      }
    }

    // Ensure every topic has count and twigs (from explicit twigs -> proto -> journal)
    for (var idx = 0; idx < list.length; idx++) {
      var topic = list[idx];
      var matchingJournal = journalItems.filter(function (it) {
        return it && (it.topic === topic.name || it.topic === topic.id);
      });
      topic.count = matchingJournal.length;

      if (!topic.twigs || !topic.twigs.length) {
        var matchingProto = protoItems.filter(function (p) {
          return p && (p.topic === topic.name || p.topic === topic.id);
        });
        if (matchingProto.length) {
          topic.twigs = matchingProto.slice(0, 6);
        } else {
          topic.twigs = matchingJournal.slice(0, 5).map(function (it, n) {
            return {
              id: String(it.id || (topic.id + '-j-' + n)),
              topic: topic.name,
              title: it.title || (it.quote ? it.quote.slice(0, 26) : '想法节点'),
              quote: it.quote || '',
              detail: it.detail || '',
              source: it.source || '',
              day: it.day || '',
              at: it.at || '',
              kind: it.kind || '想法'
            };
          });
        }
      }
    }

    return list;
  }

  function topicMeta(topics, topicName) {
    for (var i = 0; i < topics.length; i++) {
      if (topics[i].name === topicName || topics[i].id === topicName) return topics[i];
    }
    return {
      name: topicName || '未分类',
      shade: '#64748b',
      tint: 'rgba(100, 116, 139, 0.12)'
    };
  }

  function updateHeadSubtitle() {
    var root = getTabRoot();
    if (!root) return;
    var titleEl = root.querySelector('#jHeadTitle');
    var sub = root.querySelector('#jHeadSub');
    var events = getIterations();
    var buckets = groupIterations(events);
    var journal = getMergedJournal();
    var liveIdeaCount = journal.filter(function (it) { return it && it.isLiveIdea; }).length;
    var titleMap = {
      engine: '引擎核 · 迭代流水',
      client: '客户端 · 迭代流水',
      site: '官网 · 迭代流水',
      all: '三线全量迭代总表'
    };
    if (titleEl) {
      titleEl.textContent = ui.subtab === 'ideas'
        ? '初心、想法地图与省钱试算'
        : (titleMap[ui.trackScope] || '迭代流水');
    }
    if (!sub) return;
    if (ui.subtab === 'ideas') {
      var ideaTxt = '统领引擎核、客户端、官网三大域的产品初心 · 共 ' + journal.length + ' 条想法节点';
      if (liveIdeaCount > 0) ideaTxt += '（含 ' + liveIdeaCount + ' 条迭代实时续记）';
      sub.textContent = ideaTxt;
    } else {
      var scopedCount = ui.trackScope === 'all'
        ? buckets.length
        : buckets.filter(function (b) { return b.track === ui.trackScope; }).length;
      sub.textContent = (ui.trackScope === 'all' ? '汇总三域全部 ' : '当前域匹配 ') + scopedCount + ' 个迭代（总库 ' + buckets.length + ' 个迭代 / ' + events.length + ' 条记录）';
    }
  }

  // ---- Iterations Subview ----

  function syncIterationFilterOptions(root, events) {
    var statusSel = root.querySelector('#jStatus');
    var actorSel = root.querySelector('#jActor');
    if (!statusSel || !actorSel) return;

    var statusSet = new Set();
    var actorSet = new Set();
    for (var i = 0; i < events.length; i++) {
      var ev = events[i];
      if (!ev) continue;
      if (ev.status) statusSet.add(ev.status);
      actorSet.add((ev.actor || '').trim() || '未知');
    }

    var statuses = Array.from(statusSet);
    var actors = Array.from(actorSet).sort();
    var statusKey = statuses.join('\u0001');
    var actorKey = actors.join('\u0001');

    if (statusKey !== ui.lastStatusKey) {
      ui.lastStatusKey = statusKey;
      var sHtml = '<option value="">全部状态</option>';
      for (var s = 0; s < statuses.length; s++) {
        sHtml += '<option value="' + safeEsc(statuses[s]) + '">' + safeEsc(statuses[s]) + '</option>';
      }
      safePut(statusSel, sHtml);
      statusSel.value = statuses.indexOf(ui.iterStatus) >= 0 ? ui.iterStatus : '';
      ui.iterStatus = statusSel.value;
    }

    if (actorKey !== ui.lastActorKey) {
      ui.lastActorKey = actorKey;
      var aHtml = '<option value="">全部执行者</option>';
      for (var a = 0; a < actors.length; a++) {
        aHtml += '<option value="' + safeEsc(actors[a]) + '">' + safeEsc(actors[a]) + '</option>';
      }
      safePut(actorSel, aHtml);
      actorSel.value = actors.indexOf(ui.iterActor) >= 0 ? ui.iterActor : '';
      ui.iterActor = actorSel.value;
    }
  }

  function captureOpenEntryIds(root) {
    var entries = root.querySelectorAll('#jList details.entry');
    if (!entries.length) return;
    entries.forEach(function (el) {
      var id = el.getAttribute('data-entry-id');
      if (!id) return;
      if (el.open) {
        ui.openIds.add(id);
      } else {
        ui.openIds.delete(id);
      }
    });
  }

  function bucketMatchesFilter(bucket, q, statusFilter, actorFilter, trackScope) {
    if (trackScope && trackScope !== 'all' && bucket.track !== trackScope) {
      return false;
    }
    if (statusFilter) {
      var hasStatus = bucket.status === statusFilter || bucket.statuses.indexOf(statusFilter) >= 0;
      if (!hasStatus) return false;
    }
    if (actorFilter) {
      if (bucket.actors.indexOf(actorFilter) < 0) return false;
    }
    if (q) {
      var hay = [bucket.id, bucket.title, bucket.area, bucket.status, bucket.actor].join(' ');
      for (var i = 0; i < bucket.events.length; i++) {
        var e = bucket.events[i];
        hay += ' ' + [e.title, e.area, e.status, e.actor, e.change, e.check, e.next, e.ref].join(' ');
      }
      if (hay.toLowerCase().indexOf(q) < 0) return false;
    }
    return true;
  }

  function renderTimelinePoint(ev) {
    var actor = (ev.actor || '').trim() || '未知';
    var html = '<div class="tl-point">';
    html += '<div class="tl-head">';
    html += '<span class="tl-time">' + safeEsc(safeFmtStamp(ev.time)) + '</span>';
    html += statusBadgeHtml(ev.status);
    html += '<span class="tl-actor">' + safeEsc(actor) + '</span>';
    html += '<code class="tl-id">' + safeEsc(ev.id) + '</code>';
    html += '</div>';

    if (ev.change) {
      html += '<div class="tl-row"><span class="tl-label">改动</span><div class="tl-val">' + safeEsc(ev.change) + '</div></div>';
    }
    if (ev.check) {
      html += '<div class="tl-row"><span class="tl-label">验证</span><div class="tl-val">' + safeEsc(ev.check) + '</div></div>';
    }
    if (ev.next) {
      html += '<div class="tl-row"><span class="tl-label">下一步</span><div class="tl-val">' + safeEsc(ev.next) + '</div></div>';
    }
    if (ev.ref) {
      html += '<div class="tl-row"><span class="tl-label">证据</span><div class="tl-val tl-ref">' + safeEsc(ev.ref) + '</div></div>';
    }
    html += '</div>';
    return html;
  }

  function renderIterationsList(root) {
    var events = getIterations();
    syncIterationFilterOptions(root, events);

    var scanEl = root.querySelector('#jScan');
    if (scanEl) {
      var scanText = formatScanStatus(typeof state !== 'undefined' && state ? state.memoryScan : null);
      scanEl.textContent = scanText;
      scanEl.hidden = !scanText;
    }

    var buckets = groupIterations(events);
    var q = ui.iterSearch.trim().toLowerCase();
    var chipsEl = root.querySelector('#jTrackChips');
    if (chipsEl) {
      var counts = { all: buckets.length, engine: 0, client: 0, site: 0 };
      buckets.forEach(function (b) { if (counts[b.track] != null) counts[b.track]++; });
      var defs = [
        ['all', '全部三域 (' + counts.all + ')'],
        ['engine', '引擎核 (' + counts.engine + ')'],
        ['client', '客户端 (' + counts.client + ')'],
        ['site', '官网 (' + counts.site + ')']
      ];
      safePut(chipsEl, defs.map(function (d) {
        var act = ui.trackScope === d[0] ? ' active' : '';
        return '<button type="button" class="chip' + act + '" data-jtrack="' + d[0] + '">' + safeEsc(d[1]) + '</button>';
      }).join(''));
    }
    var filtered = buckets.filter(function (b) {
      return bucketMatchesFilter(b, q, ui.iterStatus, ui.iterActor, ui.trackScope);
    });

    var countEl = root.querySelector('#jCount');
    if (countEl) {
      var shownCount = Math.min(filtered.length, ui.iterLimit);
      countEl.textContent = '显示 ' + shownCount + ' / ' + filtered.length + ' 个迭代（共 ' + events.length + ' 条）';
    }

    var listEl = root.querySelector('#jList');
    if (!listEl) return;

    if (!filtered.length) {
      safePut(listEl, '<div class="empty-state">没有匹配的迭代记录。</div>');
      return;
    }

    var visible = filtered.slice(0, ui.iterLimit);
    if (!ui.userToggled && ui.openIds.size === 0 && visible.length > 0) {
      ui.openIds.add(visible[0].id);
    }

    var html = '';
    for (var i = 0; i < visible.length; i++) {
      var b = visible[i];
      var isOpen = ui.openIds.has(b.id);
      var tBadgeLabel = b.track === 'client' ? '客户端' : b.track === 'site' ? '官网' : '引擎核';
      html += '<details class="entry" data-entry-id="' + safeEsc(b.id) + '"' + (isOpen ? ' open' : '') + '>';
      html += '<summary class="entry-head">';
      html += statusBadgeHtml(b.status);
      html += '<span class="track-badge ' + safeEsc(b.track) + '">' + tBadgeLabel + '</span>';
      html += '<span class="entry-title">' + safeEsc(b.title) + '</span>';
      if (b.area) {
        html += '<span class="entry-area">' + safeEsc(b.area) + '</span>';
      }
      html += '<span class="entry-meta">';
      html += '<span class="entry-actor">' + safeEsc(b.actor) + '</span>';
      html += '<span class="entry-steps">' + b.events.length + ' 条</span>';
      html += '<span class="entry-time">' + safeEsc(safeFmtStamp(b.latest.time)) + '</span>';
      html += '</span>';
      html += '</summary>';
      html += '<div class="entry-body">';
      for (var j = 0; j < b.events.length; j++) {
        html += renderTimelinePoint(b.events[j]);
      }
      html += '</div>';
      html += '</details>';
    }

    if (filtered.length > ui.iterLimit) {
      var remain = filtered.length - ui.iterLimit;
      html += '<div class="list-more"><button type="button" class="btn" id="jShowMore">显示更多（剩余 ' + remain + ' 个）</button></div>';
    }

    safePut(listEl, html);
  }

  // ---- Ideas Subview: Mind-Map ----

  function buildStemHtml(topic, isLeft) {
    var active = ui.ideaTopic === topic.name;
    var dimmed = Boolean(ui.ideaTopic && !active);
    var cls = 'mind-stem' + (isLeft ? ' left' : '') + (active ? ' active' : '') + (dimmed ? ' dimmed' : '');
    var style = '--branch-shade:' + safeEsc(topic.shade) + ';--branch-tint:' + safeEsc(topic.tint) + ';';

    var html = '<div class="' + cls + '" data-topic="' + safeEsc(topic.name) + '" style="' + style + '">';
    html += '<button type="button" class="mind-branch" data-branch-topic="' + safeEsc(topic.name) + '" style="border-color:' + safeEsc(topic.shade) + ';background:' + safeEsc(topic.tint) + ';">';
    html += '<span class="mind-dot" style="background:' + safeEsc(topic.shade) + ';"></span>';
    html += '<span class="mind-branch-name">' + safeEsc(topic.name) + '</span>';
    html += '<span class="mind-branch-count">' + topic.count + '</span>';
    html += '</button>';

    if (topic.twigs && topic.twigs.length) {
      html += '<div class="mind-twigs">';
      for (var i = 0; i < topic.twigs.length; i++) {
        var tw = topic.twigs[i];
        var twigKey = topic.name + '::' + (tw.id || i);
        ui.twigLookup.set(twigKey, { twig: tw, topic: topic });
        html += '<button type="button" class="mind-twig" data-twig-key="' + safeEsc(twigKey) + '" style="border-color:' + safeEsc(topic.shade) + ';background:' + safeEsc(topic.tint) + ';">';
        html += safeEsc(tw.title || tw.quote || '节点');
        html += '</button>';
      }
      html += '</div>';
    }

    html += '</div>';
    return html;
  }

  function renderMindMap(root, topics) {
    var host = root.querySelector('#jMindHost');
    if (!host) return;
    ui.twigLookup.clear();

    var leftTopics = topics.slice(0, 3);
    var rightTopics = topics.slice(3, 6);
    // If more than 6 topics exist, alternate placing extras on right/left
    for (var extra = 6; extra < topics.length; extra++) {
      if (extra % 2 === 0) leftTopics.push(topics[extra]);
      else rightTopics.push(topics[extra]);
    }

    var filterPill = ui.ideaTopic
      ? '<span class="mind-filter-tag">已按主题筛选：<strong>' + safeEsc(ui.ideaTopic) + '</strong> <button type="button" class="btn-link" id="jClearTopic">清除</button></span>'
      : '<span class="mind-hint">点击分支筛选下方想法，点击末梢查看节点详情</span>';

    var html = '';
    html += '<div class="card-bar mind-bar">';
    html += '<div class="card-title">想法地图</div>';
    html += '<div class="mind-bar-right">' + filterPill + '</div>';
    html += '</div>';

    html += '<div class="mind-stage" id="jMindStage">';
    html += '<svg class="mind-veins" id="jMindVeins" aria-hidden="true"></svg>';
    html += '<div class="mind-col mind-col-left">';
    for (var l = 0; l < leftTopics.length; l++) {
      html += buildStemHtml(leftTopics[l], true);
    }
    html += '</div>';

    html += '<div class="mind-center">';
    html += '<button type="button" class="mind-root" id="jMindRoot" title="重置主题筛选">Axon 想法</button>';
    html += '</div>';

    html += '<div class="mind-col mind-col-right">';
    for (var r = 0; r < rightTopics.length; r++) {
      html += buildStemHtml(rightTopics[r], false);
    }
    html += '</div>';
    html += '</div>';

    safePut(host, html);
    observeMindStage(root);
    scheduleVeinDraw(root);
  }

  function drawMindVeins(root) {
    if (!root) root = getTabRoot();
    if (!root) return;
    var stage = root.querySelector('#jMindStage');
    var svg = root.querySelector('#jMindVeins');
    var center = root.querySelector('#jMindRoot');
    if (!stage || !svg || !center) return;

    var stageRect = stage.getBoundingClientRect();
    if (!stageRect || stageRect.width < 10 || stageRect.height < 10) return;

    var w = Math.round(stageRect.width);
    var h = Math.round(stageRect.height);
    svg.setAttribute('viewBox', '0 0 ' + w + ' ' + h);
    svg.setAttribute('width', String(w));
    svg.setAttribute('height', String(h));

    var rootRect = center.getBoundingClientRect();
    var rxLeft = rootRect.left - stageRect.left;
    var rxRight = rootRect.right - stageRect.left;
    var ry = rootRect.top - stageRect.top + rootRect.height / 2;

    var stems = stage.querySelectorAll('.mind-stem');
    var paths = [];

    stems.forEach(function (stem) {
      var branch = stem.querySelector('.mind-branch');
      if (!branch) return;
      var isLeft = stem.classList.contains('left');
      var topicName = stem.getAttribute('data-topic') || '';
      var shade = stem.style.getPropertyValue('--branch-shade') || '#64748b';
      var isActive = ui.ideaTopic && ui.ideaTopic === topicName;
      var isDimmed = ui.ideaTopic && ui.ideaTopic !== topicName;

      var bRect = branch.getBoundingClientRect();
      var sx = isLeft ? rxLeft : rxRight;
      var sy = ry;
      var ex = isLeft ? (bRect.right - stageRect.left) : (bRect.left - stageRect.left);
      var ey = bRect.top - stageRect.top + bRect.height / 2;
      var dx = (ex - sx) * 0.5;

      var d = 'M ' + sx.toFixed(1) + ' ' + sy.toFixed(1) +
        ' C ' + (sx + dx).toFixed(1) + ' ' + sy.toFixed(1) + ', ' +
        (ex - dx).toFixed(1) + ' ' + ey.toFixed(1) + ', ' +
        ex.toFixed(1) + ' ' + ey.toFixed(1);

      var strokeW = isActive ? '3' : '2';
      var opacity = isDimmed ? '0.24' : (isActive ? '0.95' : '0.62');
      paths.push(
        '<path d="' + d + '" fill="none" stroke="' + safeEsc(shade.trim()) +
        '" stroke-width="' + strokeW + '" stroke-opacity="' + opacity + '" stroke-linecap="round"/>'
      );

      // Subtle veins from branch head to each twig
      var twigs = stem.querySelectorAll('.mind-twig');
      var bx = isLeft ? (bRect.left - stageRect.left) : (bRect.right - stageRect.left);
      var by = ey;
      twigs.forEach(function (tw) {
        var tRect = tw.getBoundingClientRect();
        if (!tRect.width || !tRect.height) return;
        var tx = isLeft ? (tRect.right - stageRect.left) : (tRect.left - stageRect.left);
        var ty = tRect.top - stageRect.top + tRect.height / 2;
        var tdx = (tx - bx) * 0.45;
        var td = 'M ' + bx.toFixed(1) + ' ' + by.toFixed(1) +
          ' C ' + (bx + tdx).toFixed(1) + ' ' + by.toFixed(1) + ', ' +
          (tx - tdx).toFixed(1) + ' ' + ty.toFixed(1) + ', ' +
          tx.toFixed(1) + ' ' + ty.toFixed(1);
        paths.push(
          '<path d="' + td + '" fill="none" stroke="' + safeEsc(shade.trim()) +
          '" stroke-width="1.25" stroke-opacity="' + (isDimmed ? '0.16' : '0.38') + '" stroke-linecap="round"/>'
        );
      });
    });

    svg.innerHTML = paths.join('');
  }

  function scheduleVeinDraw(root) {
    if (ui.veinRaf && typeof cancelAnimationFrame === 'function') {
      cancelAnimationFrame(ui.veinRaf);
    }
    var run = function () {
      ui.veinRaf = 0;
      drawMindVeins(root || getTabRoot());
    };
    if (typeof requestAnimationFrame === 'function') {
      ui.veinRaf = requestAnimationFrame(run);
    } else {
      setTimeout(run, 0);
    }
  }

  function observeMindStage(root) {
    var stage = root.querySelector('#jMindStage');
    if (!stage) return;

    if (ui.resizeObserver) {
      try { ui.resizeObserver.disconnect(); } catch (_) {}
      ui.resizeObserver = null;
    }
    if (typeof ResizeObserver === 'function') {
      ui.resizeObserver = new ResizeObserver(function (entries) {
        for (var i = 0; i < entries.length; i++) {
          var cr = entries[i].contentRect;
          if (cr && cr.width > 10 && cr.height > 10) {
            scheduleVeinDraw(root);
            break;
          }
        }
      });
      ui.resizeObserver.observe(stage);
    }

    if (ui.intersectionObserver) {
      try { ui.intersectionObserver.disconnect(); } catch (_) {}
      ui.intersectionObserver = null;
    }
    if (typeof IntersectionObserver === 'function') {
      ui.intersectionObserver = new IntersectionObserver(function (entries) {
        for (var i = 0; i < entries.length; i++) {
          if (entries[i].isIntersecting) {
            scheduleVeinDraw(root);
            break;
          }
        }
      });
      ui.intersectionObserver.observe(stage);
    }

    if (!ui.windowResizeBound && typeof window !== 'undefined') {
      ui.windowResizeBound = true;
      window.addEventListener('resize', function () {
        if (ui.subtab === 'ideas') scheduleVeinDraw(getTabRoot());
      });
    }
  }

  function openNodeDetailModal(item, topicObj) {
    var title = item.title || item.topic || '想法详情';
    var shade = topicObj ? topicObj.shade : '#2563eb';
    var tint = topicObj ? topicObj.tint : 'rgba(37, 99, 235, 0.12)';

    var html = '<div class="idea-modal">';
    html += '<div class="idea-modal-meta">';
    if (item.topic) {
      html += '<span class="tag" style="color:' + safeEsc(shade) + ';background:' + safeEsc(tint) + ';border-color:' + safeEsc(shade) + ';">' + safeEsc(item.topic) + '</span>';
    }
    if (item.kind) {
      html += '<span class="tag">' + safeEsc(item.kind) + '</span>';
    }
    if (item.at || item.day) {
      html += '<span class="muted">' + safeEsc(item.at ? safeFmtStamp(item.at) : item.day) + '</span>';
    }
    html += '</div>';

    if (item.quote) {
      html += '<blockquote class="idea-quote">' + safeEsc(item.quote) + '</blockquote>';
    }
    if (item.detail) {
      html += '<p class="idea-detail">' + safeEsc(item.detail) + '</p>';
    }
    if (item.source) {
      html += '<div class="idea-source">来源：' + safeEsc(item.source) + '</div>';
    }
    html += '</div>';
    safeOpenModal(title, html);
  }

  // ---- Ideas Subview: Daily Evolution + Journal List ----

  function renderIdeasJournalSection(root, topics, days, journalItems) {
    var host = root.querySelector('#jIdeaJournalHost');
    if (!host) return;
    ui.ideaLookup.clear();

    var q = ui.ideaSearch.trim().toLowerCase();
    var filtered = journalItems.filter(function (it) {
      if (!it) return false;
      var itemDay = it.day || (typeof it.at === 'string' && it.at.length >= 10 ? it.at.slice(0, 10) : '');
      if (ui.ideaDay && itemDay !== ui.ideaDay) return false;
      if (ui.ideaTopic && it.topic !== ui.ideaTopic) return false;
      if (q) {
        var hay = [it.title, it.quote, it.detail, it.source, it.topic, it.kind, it.day].join(' ').toLowerCase();
        if (hay.indexOf(q) < 0) return false;
      }
      return true;
    });

    // Preserve focus if user is typing in #iSearch
    var activeEl = typeof document !== 'undefined' ? document.activeElement : null;
    var hadSearchFocus = activeEl && activeEl.id === 'iSearch';
    var selStart = hadSearchFocus ? activeEl.selectionStart : null;
    var selEnd = hadSearchFocus ? activeEl.selectionEnd : null;

    var html = '';
    html += '<div class="card-bar">';
    html += '<div class="card-title">每日演进与想法流水</div>';
    html += '<span class="muted" id="iCount">显示 ' + filtered.length + ' / ' + journalItems.length + ' 条</span>';
    html += '</div>';

    // Horizontal date-strip
    html += '<div class="date-strip" id="iDateStrip">';
    html += '<button type="button" class="date-pill' + (ui.ideaDay === '' ? ' active' : '') + '" data-day="">全部日期<span class="date-pill-sub">' + journalItems.length + ' 条</span></button>';
    for (var d = 0; d < days.length; d++) {
      var dayObj = days[d];
      var isDayActive = ui.ideaDay === dayObj.date;
      var shortDate = dayObj.date.length >= 10 ? dayObj.date.slice(5) : dayObj.date;
      html += '<button type="button" class="date-pill' + (isDayActive ? ' active' : '') + '" data-day="' + safeEsc(dayObj.date) + '">';
      html += '<span class="date-pill-date">' + safeEsc(shortDate) + '</span>';
      if (dayObj.title) {
        html += '<span class="date-pill-sub">' + safeEsc(dayObj.title) + '</span>';
      }
      html += '</button>';
    }
    html += '</div>';

    // Filter controls (search + topic dropdown)
    html += '<div class="card-bar idea-filters">';
    html += '<input type="search" id="iSearch" class="input" placeholder="搜索原话、细节、来源或标签…" value="' + safeEsc(ui.ideaSearch) + '">';
    html += '<select id="iTopic" class="select">';
    html += '<option value="">全部主题</option>';
    for (var t = 0; t < topics.length; t++) {
      var selected = ui.ideaTopic === topics[t].name ? ' selected' : '';
      html += '<option value="' + safeEsc(topics[t].name) + '"' + selected + '>' + safeEsc(topics[t].name) + ' (' + topics[t].count + ')</option>';
    }
    html += '</select>';
    html += '</div>';

    // Selected-day intro card
    if (ui.ideaDay) {
      var curDay = null;
      for (var cd = 0; cd < days.length; cd++) {
        if (days[cd].date === ui.ideaDay) { curDay = days[cd]; break; }
      }
      if (curDay) {
        html += '<div class="day-intro">';
        html += '<div class="day-intro-head"><span class="day-intro-date">' + safeEsc(curDay.date) + '</span><strong>' + safeEsc(curDay.title) + '</strong></div>';
        if (curDay.summary) {
          html += '<p class="day-intro-summary">' + safeEsc(curDay.summary) + '</p>';
        }
        if (curDay.question) {
          html += '<div class="day-intro-question">关键疑问：' + safeEsc(curDay.question) + '</div>';
        }
        html += '</div>';
      }
    }

    // Filtered .idea-card items
    html += '<div class="idea-list" id="iIdeaList">';
    if (!filtered.length) {
      html += '<div class="empty-state">当前筛选条件下暂无想法记录。</div>';
    } else {
      for (var i = 0; i < filtered.length; i++) {
        var it = filtered[i];
        var meta = topicMeta(topics, it.topic);
        var itemKey = String(it.id || ('idea-' + i));
        ui.ideaLookup.set(itemKey, { item: it, topic: meta });

        html += '<article class="idea-card' + (it.isLiveIdea ? ' is-live' : '') + '" data-idea-key="' + safeEsc(itemKey) + '" style="--topic-shade:' + safeEsc(meta.shade) + ';--topic-tint:' + safeEsc(meta.tint) + ';">';
        html += '<div class="idea-card-head">';
        html += '<span class="tag idea-topic-tag" style="color:' + safeEsc(meta.shade) + ';background:' + safeEsc(meta.tint) + ';border-color:' + safeEsc(meta.shade) + ';">' + safeEsc(it.topic || '未分类') + '</span>';
        if (it.kind) {
          html += '<span class="tag idea-kind-tag">' + safeEsc(it.kind) + '</span>';
        }
        if (it.isLiveIdea) {
          html += '<span class="tag tone-info">实时续记</span>';
        }
        html += '<span class="idea-card-time">' + safeEsc(it.at ? safeFmtStamp(it.at) : (it.day || '')) + '</span>';
        html += '</div>';

        if (it.title) {
          html += '<h4 class="idea-card-title"><button type="button" class="btn-link idea-open-btn" data-idea-key="' + safeEsc(itemKey) + '">' + safeEsc(it.title) + '</button></h4>';
        }
        if (it.quote) {
          html += '<blockquote class="idea-quote">' + safeEsc(it.quote) + '</blockquote>';
        }
        if (it.detail) {
          html += '<p class="idea-detail">' + safeEsc(it.detail) + '</p>';
        }
        if (it.source) {
          html += '<div class="idea-card-foot"><span class="idea-source">' + safeEsc(it.source) + '</span></div>';
        }
        html += '</article>';
      }
    }
    html += '</div>';

    safePut(host, html);

    if (hadSearchFocus) {
      var newInput = host.querySelector('#iSearch');
      if (newInput) {
        newInput.focus();
        if (selStart != null && selEnd != null && typeof newInput.setSelectionRange === 'function') {
          try { newInput.setSelectionRange(selStart, selEnd); } catch (_) {}
        }
      }
    }
  }

  // ---- Ideas Subview: Purpose & Savings Estimator ----

  function computeSavings(c) {
    var sub = Math.max(0, Number(c.subMonthly) || 0);
    var tasks = Math.max(0, Number(c.tasksPerMonth) || 0);
    var freePct = Math.min(100, Math.max(0, Number(c.freePoolPct) || 0));
    var unit = Math.max(0, Number(c.paidUnitCost) || 0);
    var fx = Math.max(0.1, Number(c.fxRate) || 7.2);

    var freeTasks = Math.round(tasks * (freePct / 100));
    var paidTasks = Math.max(0, tasks - freeTasks);
    var axonMonthly = paidTasks * unit;
    var savingMonthly = sub - axonMonthly;
    var savingPct = sub > 0 ? (savingMonthly / sub) * 100 : 0;
    var savingYearly = savingMonthly * 12;

    var effCostPerTask = (1 - freePct / 100) * unit;
    var breakEvenTasks = effCostPerTask > 0 ? Math.ceil(sub / effCostPerTask) : Infinity;

    var maxPaidCost = tasks * unit;
    var breakEvenFreePct = maxPaidCost > 0
      ? Math.max(0, Math.min(100, (1 - sub / maxPaidCost) * 100))
      : 0;

    return {
      sub: sub,
      tasks: tasks,
      freePct: freePct,
      unit: unit,
      fx: fx,
      freeTasks: freeTasks,
      paidTasks: paidTasks,
      axonMonthly: axonMonthly,
      savingMonthly: savingMonthly,
      savingPct: savingPct,
      savingYearly: savingYearly,
      breakEvenTasks: breakEvenTasks,
      breakEvenFreePct: breakEvenFreePct
    };
  }

  function renderPurposeBody(root) {
    var body = root.querySelector('#jPurposeBody');
    if (!body) return;
    var ideas = getIdeasRoot();

    if (ui.purposeTab === 'turns') {
      var turns = Array.isArray(ideas.purposeTurns) ? ideas.purposeTurns : [];
      if (!turns.length) {
        safePut(body, '<div class="empty-state">暂无原话演进数据。</div>');
        return;
      }
      var refById = new Map();
      var rawJournal = Array.isArray(ideas.journal) ? ideas.journal : [];
      var rawProto = Array.isArray(ideas.proto) ? ideas.proto : [];
      for (var rj = 0; rj < rawJournal.length; rj++) {
        if (rawJournal[rj] && rawJournal[rj].id) refById.set(rawJournal[rj].id, rawJournal[rj]);
      }
      for (var rp = 0; rp < rawProto.length; rp++) {
        if (rawProto[rp] && rawProto[rp].id && !refById.has(rawProto[rp].id)) refById.set(rawProto[rp].id, rawProto[rp]);
      }
      var tHtml = '<div class="purpose-turns">';
      for (var i = 0; i < turns.length; i++) {
        var tr = turns[i] || {};
        var ref = tr.id ? refById.get(tr.id) : null;
        var stamp = tr.at || tr.day || tr.time || (ref && (ref.at || ref.day)) || '';
        var quote = tr.quote || (ref && ref.quote) || '';
        var text = tr.text || tr.summary || tr.detail || (ref && ref.detail) || '';
        tHtml += '<div class="purpose-turn">';
        tHtml += '<div class="purpose-turn-idx">' + String(i + 1).padStart(2, '0') + '</div>';
        tHtml += '<div class="purpose-turn-main">';
        tHtml += '<div class="purpose-turn-title">' + safeEsc(tr.title || (ref && ref.title) || ('演进 #' + (i + 1))) + '</div>';
        if (stamp) {
          tHtml += '<div class="purpose-turn-meta">' + safeEsc(stamp) + (ref && ref.source ? ' · ' + safeEsc(ref.source) : '') + '</div>';
        }
        if (quote) {
          tHtml += '<div class="purpose-turn-text">“' + safeEsc(quote) + '”</div>';
        }
        if (text) {
          tHtml += '<div class="purpose-turn-text muted" style="margin-top:2px">' + safeEsc(text) + '</div>';
        }
        tHtml += '</div>';
        tHtml += '</div>';
      }
      tHtml += '</div>';
      safePut(body, tHtml);
      return;
    }

    if (ui.purposeTab === 'cases') {
      var cases = Array.isArray(ideas.proofCases) ? ideas.proofCases : [];
      if (!cases.length) {
        safePut(body, '<div class="empty-state">暂无真实交付案例。</div>');
        return;
      }
      var cHtml = '<div class="proof-cases">';
      for (var j = 0; j < cases.length; j++) {
        var cs = cases[j] || {};
        var toneIdx = typeof cs.toneIdx === 'number' ? Math.abs(cs.toneIdx) % PROOF_TONES.length : (j % PROOF_TONES.length);
        var tone = PROOF_TONES[toneIdx];
        cHtml += '<div class="proof-case" style="border-left:3px solid ' + safeEsc(tone.shade) + ';">';
        cHtml += '<div class="proof-case-head">';
        cHtml += '<strong class="proof-case-name">' + safeEsc(cs.name || cs.id || ('案例 #' + (j + 1))) + '</strong>';
        if (cs.kind) {
          cHtml += '<span class="tag" style="color:' + safeEsc(tone.shade) + ';background:' + safeEsc(tone.tint) + ';border-color:' + safeEsc(tone.shade) + ';">' + safeEsc(cs.kind) + '</span>';
        }
        if (cs.time) {
          cHtml += '<span class="proof-case-time">' + safeEsc(cs.time) + '</span>';
        }
        cHtml += '</div>';
        if (cs.summary) {
          cHtml += '<p class="proof-case-summary">' + safeEsc(cs.summary) + '</p>';
        }
        cHtml += '</div>';
      }
      cHtml += '</div>';
      safePut(body, cHtml);
      return;
    }

    // Savings calculator ('calc')
    var r = computeSavings(ui.calc);
    var presets = [20, 100, 200, 400];
    var html = '<div class="calc-wrap" id="jCalcWrap">';
    html += '<div class="calc-controls">';

    html += '<div class="calc-presets">';
    html += '<span class="calc-label">对比月订阅：</span>';
    for (var p = 0; p < presets.length; p++) {
      var val = presets[p];
      var active = Math.abs(ui.calc.subMonthly - val) < 0.01 ? ' active' : '';
      html += '<button type="button" class="btn-chip' + active + '" data-calc-preset="' + val + '">$' + val + '/月</button>';
    }
    html += '</div>';

    html += '<div class="calc-grid">';
    html += '<label class="calc-field"><span>固定月订阅 (USD/月)</span>' +
      '<input type="number" id="cSub" min="0" max="2000" step="10" value="' + safeEsc(ui.calc.subMonthly) + '">' +
      '<input type="range" id="cSubRange" min="0" max="600" step="10" value="' + safeEsc(Math.min(600, ui.calc.subMonthly)) + '"></label>';

    html += '<label class="calc-field"><span>每月任务数 (次/月)</span>' +
      '<input type="number" id="cTasks" min="0" max="5000" step="10" value="' + safeEsc(ui.calc.tasksPerMonth) + '">' +
      '<input type="range" id="cTasksRange" min="10" max="1000" step="10" value="' + safeEsc(Math.min(1000, ui.calc.tasksPerMonth)) + '"></label>';

    html += '<label class="calc-field"><span>免费池路由占比 (%)</span>' +
      '<input type="number" id="cFree" min="0" max="100" step="5" value="' + safeEsc(ui.calc.freePoolPct) + '">' +
      '<input type="range" id="cFreeRange" min="0" max="100" step="5" value="' + safeEsc(ui.calc.freePoolPct) + '"></label>';

    html += '<label class="calc-field"><span>付费升级均价 (USD/次)</span>' +
      '<input type="number" id="cUnit" min="0" max="20" step="0.05" value="' + safeEsc(ui.calc.paidUnitCost) + '">' +
      '<input type="range" id="cUnitRange" min="0.05" max="3" step="0.05" value="' + safeEsc(Math.min(3, ui.calc.paidUnitCost)) + '"></label>';
    html += '</div>';
    html += '</div>';

    html += '<div class="calc-result" id="jCalcResult">' + buildCalcResultHtml(r) + '</div>';
    html += '</div>';
    safePut(body, html);
  }

  function buildCalcResultHtml(r) {
    var isSaving = r.savingMonthly >= 0;
    var maxCost = Math.max(r.sub, r.axonMonthly, 1);
    var subBar = Math.round((r.sub / maxCost) * 100);
    var axonBar = Math.round((r.axonMonthly / maxCost) * 100);
    var beTasksText = r.breakEvenTasks === Infinity ? '∞（全走免费池）' : (r.breakEvenTasks + ' 次/月');

    var html = '<div class="calc-kpis">';
    html += '<div class="calc-kpi"><div class="calc-kpi-label">原订阅月费</div><div class="calc-kpi-val">$' + r.sub.toFixed(2) + '</div><div class="calc-kpi-sub">约 ¥' + Math.round(r.sub * r.fx) + '/月</div></div>';
    html += '<div class="calc-kpi"><div class="calc-kpi-label">Axon 路由月费</div><div class="calc-kpi-val">$' + r.axonMonthly.toFixed(2) + '</div><div class="calc-kpi-sub">免费 ' + r.freeTasks + ' 次 · 付费 ' + r.paidTasks + ' 次</div></div>';
    html += '<div class="calc-kpi ' + (isSaving ? 'tone-ok' : 'tone-warn') + '"><div class="calc-kpi-label">' + (isSaving ? '每月净节省' : '超出订阅') + '</div><div class="calc-kpi-val">' + (isSaving ? '$' + r.savingMonthly.toFixed(2) : '+$' + Math.abs(r.savingMonthly).toFixed(2)) + '</div><div class="calc-kpi-sub">' + (isSaving ? '省 ' + r.savingPct.toFixed(1) + '% · 年省 $' + Math.round(r.savingYearly) : '建议提高免费池占比') + '</div></div>';
    html += '<div class="calc-kpi"><div class="calc-kpi-label">盈亏平衡点</div><div class="calc-kpi-val">' + safeEsc(beTasksText) + '</div><div class="calc-kpi-sub">当前量需免费池 ≥ ' + r.breakEvenFreePct.toFixed(0) + '%</div></div>';
    html += '</div>';

    html += '<div class="calc-bars">';
    html += '<div class="calc-bar-row"><span>固定订阅</span><div class="calc-bar-track"><div class="calc-bar-fill sub" style="width:' + subBar + '%;"></div></div><span>$' + r.sub.toFixed(0) + '</span></div>';
    html += '<div class="calc-bar-row"><span>Axon 路由</span><div class="calc-bar-track"><div class="calc-bar-fill axon" style="width:' + axonBar + '%;"></div></div><span>$' + r.axonMonthly.toFixed(2) + '</span></div>';
    html += '</div>';
    return html;
  }

  function renderPurposeCard(root) {
    var host = root.querySelector('#jPurposeHost');
    if (!host) return;
    var tabs = [
      { id: 'turns', label: '原话演进' },
      { id: 'cases', label: '真实交付案例' },
      { id: 'calc', label: '省钱试算器' }
    ];
    var html = '<div class="card-bar">';
    html += '<div class="card-title">初衷与试算</div>';
    html += '<div class="subtabs purpose-tabs">';
    for (var i = 0; i < tabs.length; i++) {
      var active = ui.purposeTab === tabs[i].id ? ' active' : '';
      html += '<button type="button" class="subtab' + active + '" data-purpose-tab="' + tabs[i].id + '">' + tabs[i].label + '</button>';
    }
    html += '</div>';
    html += '</div>';
    html += '<div class="purpose-body" id="jPurposeBody"></div>';
    safePut(host, html);
    renderPurposeBody(root);
  }

  function renderIdeasSubview(root) {
    var ideas = getIdeasRoot();
    var journalItems = getMergedJournal();
    var protoItems = normalizeProto(ideas.proto);
    var topics = normalizeTopics(ideas.topics, journalItems, protoItems);
    var days = normalizeDays(ideas.days, journalItems);

    renderMindMap(root, topics);
    renderIdeasJournalSection(root, topics, days, journalItems);
    if (!root.querySelector('#jPurposeBody')) {
      renderPurposeCard(root);
    }
  }

  // ---- Subtab Switching & Event Binding ----

  function applySubtabVisibility(root) {
    var iterPane = root.querySelector('#jPaneIterations');
    var ideasPane = root.querySelector('#jPaneIdeas');
    if (iterPane) iterPane.hidden = ui.subtab !== 'iterations';
    if (ideasPane) ideasPane.hidden = ui.subtab !== 'ideas';

    if (ui.subtab === 'ideas') {
      renderIdeasSubview(root);
      scheduleVeinDraw(root);
    } else {
      renderIterationsList(root);
    }
  }

  function bindEvents(root) {
    root.addEventListener('click', function (ev) {
      var target = ev.target;
      if (!target || !target.closest) return;

      // Track scope filter pill
      var trackBtn = target.closest('[data-jtrack]');
      if (trackBtn) {
        var nextTrack = trackBtn.getAttribute('data-jtrack') || 'all';
        if (nextTrack !== ui.trackScope) {
          captureOpenEntryIds(root);
          ui.trackScope = nextTrack;
          ui.iterLimit = 20;
          updateHeadSubtitle();
          renderIterationsList(root);
        }
        return;
      }

      // Show more iterations
      if (target.closest('#jShowMore')) {
        captureOpenEntryIds(root);
        ui.iterLimit += 20;
        renderIterationsList(root);
        return;
      }

      // Mind-map root or clear topic filter
      if (target.closest('#jMindRoot') || target.closest('#jClearTopic')) {
        if (ui.ideaTopic !== '') {
          ui.ideaTopic = '';
          renderIdeasSubview(root);
        }
        return;
      }

      // Mind-map branch click -> filter journal by topic
      var branchBtn = target.closest('[data-branch-topic]');
      if (branchBtn) {
        var tName = branchBtn.getAttribute('data-branch-topic') || '';
        ui.ideaTopic = ui.ideaTopic === tName ? '' : tName;
        renderIdeasSubview(root);
        return;
      }

      // Mind-map twig click -> open detail modal
      var twigBtn = target.closest('[data-twig-key]');
      if (twigBtn) {
        var twigKey = twigBtn.getAttribute('data-twig-key');
        var found = ui.twigLookup.get(twigKey);
        if (found) openNodeDetailModal(found.twig, found.topic);
        return;
      }

      // Date strip pill click
      var dayBtn = target.closest('#iDateStrip [data-day]');
      if (dayBtn) {
        ui.ideaDay = dayBtn.getAttribute('data-day') || '';
        var ideas = getIdeasRoot();
        var journalItems = getMergedJournal();
        var protoItems = normalizeProto(ideas.proto);
        var topics = normalizeTopics(ideas.topics, journalItems, protoItems);
        var days = normalizeDays(ideas.days, journalItems);
        renderIdeasJournalSection(root, topics, days, journalItems);
        return;
      }

      // Idea card title click -> open modal
      var ideaOpenBtn = target.closest('.idea-open-btn');
      if (ideaOpenBtn) {
        var ideaKey = ideaOpenBtn.getAttribute('data-idea-key');
        var rec = ui.ideaLookup.get(ideaKey);
        if (rec) openNodeDetailModal(rec.item, rec.topic);
        return;
      }

      // Purpose card 3-tab switcher
      var pBtn = target.closest('[data-purpose-tab]');
      if (pBtn) {
        var nextTab = pBtn.getAttribute('data-purpose-tab');
        if (nextTab && nextTab !== ui.purposeTab) {
          ui.purposeTab = nextTab;
          renderPurposeCard(root);
        }
        return;
      }

      // Savings calculator preset buttons
      var presetBtn = target.closest('[data-calc-preset]');
      if (presetBtn) {
        var val = Number(presetBtn.getAttribute('data-calc-preset'));
        if (!Number.isNaN(val)) {
          ui.calc.subMonthly = val;
          renderPurposeBody(root);
        }
        return;
      }
    });

    root.addEventListener('input', function (ev) {
      var target = ev.target;
      if (!target) return;

      if (target.id === 'jSearch') {
        captureOpenEntryIds(root);
        ui.iterSearch = target.value || '';
        ui.iterLimit = 20;
        renderIterationsList(root);
        return;
      }

      if (target.id === 'iSearch') {
        ui.ideaSearch = target.value || '';
        var ideas = getIdeasRoot();
        var journalItems = getMergedJournal();
        var protoItems = normalizeProto(ideas.proto);
        var topics = normalizeTopics(ideas.topics, journalItems, protoItems);
        var days = normalizeDays(ideas.days, journalItems);
        renderIdeasJournalSection(root, topics, days, journalItems);
        return;
      }

      // Savings calculator live inputs
      if (target.id === 'cSub' || target.id === 'cSubRange') {
        ui.calc.subMonthly = Math.max(0, Number(target.value) || 0);
        syncCalcInputs(root, 'cSub', 'cSubRange', ui.calc.subMonthly, 600);
        return;
      }
      if (target.id === 'cTasks' || target.id === 'cTasksRange') {
        ui.calc.tasksPerMonth = Math.max(0, Number(target.value) || 0);
        syncCalcInputs(root, 'cTasks', 'cTasksRange', ui.calc.tasksPerMonth, 1000);
        return;
      }
      if (target.id === 'cFree' || target.id === 'cFreeRange') {
        ui.calc.freePoolPct = Math.min(100, Math.max(0, Number(target.value) || 0));
        syncCalcInputs(root, 'cFree', 'cFreeRange', ui.calc.freePoolPct, 100);
        return;
      }
      if (target.id === 'cUnit' || target.id === 'cUnitRange') {
        ui.calc.paidUnitCost = Math.max(0, Number(target.value) || 0);
        syncCalcInputs(root, 'cUnit', 'cUnitRange', ui.calc.paidUnitCost, 3);
        return;
      }
    });

    root.addEventListener('change', function (ev) {
      var target = ev.target;
      if (!target) return;

      if (target.id === 'jStatus') {
        captureOpenEntryIds(root);
        ui.iterStatus = target.value || '';
        ui.iterLimit = 20;
        renderIterationsList(root);
        return;
      }

      if (target.id === 'jActor') {
        captureOpenEntryIds(root);
        ui.iterActor = target.value || '';
        ui.iterLimit = 20;
        renderIterationsList(root);
        return;
      }

      if (target.id === 'iTopic') {
        ui.ideaTopic = target.value || '';
        renderIdeasSubview(root);
        return;
      }
    });

    // Track user <details class="entry"> open/close toggles (capture phase since 'toggle' does not bubble)
    root.addEventListener('toggle', function (ev) {
      var el = ev.target;
      if (!el || !el.matches || !el.matches('details.entry')) return;
      var id = el.getAttribute('data-entry-id');
      if (!id) return;
      ui.userToggled = true;
      if (el.open) ui.openIds.add(id);
      else ui.openIds.delete(id);
    }, true);
  }

  function syncCalcInputs(root, numId, rangeId, value, rangeMax) {
    var numEl = root.querySelector('#' + numId);
    var rangeEl = root.querySelector('#' + rangeId);
    if (numEl && Number(numEl.value) !== value) numEl.value = String(value);
    if (rangeEl) rangeEl.value = String(Math.min(rangeMax, value));

    // Update active state on preset chips
    var chips = root.querySelectorAll('[data-calc-preset]');
    chips.forEach(function (chip) {
      var v = Number(chip.getAttribute('data-calc-preset'));
      chip.classList.toggle('active', Math.abs(ui.calc.subMonthly - v) < 0.01);
    });

    var resEl = root.querySelector('#jCalcResult');
    if (resEl) {
      safePut(resEl, buildCalcResultHtml(computeSavings(ui.calc)));
    }
  }

  function scaffold(root) {
    var html = '';
    html += '<div class="page-head">';
    html += '<div><h1 class="page-title" id="jHeadTitle">迭代流水</h1><p class="page-sub" id="jHeadSub"></p></div>';
    html += '</div>';

    // Subview 1: Iterations
    html += '<section class="journal-pane" id="jPaneIterations">';
    html += '<div class="card card-flush">';
    html += '<div class="card-bar">';
    html += '<div class="chips" id="jTrackChips"></div>';
    html += '<input type="search" id="jSearch" class="input" placeholder="搜索标题、模块、改动、验证、证据或 ID…">';
    html += '<select id="jStatus" class="select"><option value="">全部状态</option></select>';
    html += '<select id="jActor" class="select"><option value="">全部执行者</option></select>';
    html += '<span class="muted small" id="jCount"></span>';
    html += '<span class="scan-status" id="jScan" hidden></span>';
    html += '</div>';
    html += '<div class="entry-list" id="jList"></div>';
    html += '</div>';
    html += '</section>';

    // Subview 2: Ideas
    html += '<section class="journal-pane" id="jPaneIdeas" hidden>';
    html += '<div class="card card-flush" id="jMindHost"></div>';
    html += '<div class="card" id="jIdeaJournalHost"></div>';
    html += '<div class="card card-flush" id="jPurposeHost"></div>';
    html += '</section>';

    safePut(root, html);
    bindEvents(root);
    ui.rendered = true;
  }

  function render(requestedSub) {
    var root = (requestedSub && requestedSub.nodeType === 1) ? requestedSub : getTabRoot();
    if (!root) return;
    var wantCalc = false;
    if (requestedSub && typeof requestedSub === 'object' && !requestedSub.nodeType) {
      ui.subtab = requestedSub.mode === 'ideas' ? 'ideas' : 'iterations';
      if (requestedSub.track) {
        ui.trackScope = requestedSub.track;
        ui.iterLimit = 20;
      }
      if (requestedSub.view === 'calc' || requestedSub.view === 'turns' || requestedSub.view === 'cases') {
        ui.purposeTab = requestedSub.view;
        wantCalc = true;
      }
    } else if (typeof requestedSub === 'string' && requestedSub) {
      if (requestedSub === 'calc') {
        ui.subtab = 'ideas';
        ui.purposeTab = 'calc';
        wantCalc = true;
      } else if (requestedSub === 'ideas' || requestedSub === 'iterations') {
        ui.subtab = requestedSub;
      }
    }
    if (!ui.rendered || !root.querySelector('#jPaneIterations')) {
      ui.lastStatusKey = '';
      ui.lastActorKey = '';
      scaffold(root);
    } else if (wantCalc) {
      renderPurposeCard(root);
    }
    updateHeadSubtitle();
    applySubtabVisibility(root);
  }

  function onShow() {
    var root = getTabRoot();
    if (!root) return;
    if (!ui.rendered || !root.querySelector('#jPaneIterations')) {
      render();
      return;
    }
    updateHeadSubtitle();
    if (ui.subtab === 'ideas') {
      scheduleVeinDraw(root);
    }
  }

  function onLive() {
    var root = getTabRoot();
    if (!root || !ui.rendered) return;
    updateHeadSubtitle();

    if (ui.subtab === 'iterations') {
      captureOpenEntryIds(root);
      renderIterationsList(root);
    } else {
      // Refresh mind-map & ideas journal (to reflect any new 想法｜主题｜一句话 events) without touching purpose card/calculator state
      var ideas = getIdeasRoot();
      var journalItems = getMergedJournal();
      var protoItems = normalizeProto(ideas.proto);
      var topics = normalizeTopics(ideas.topics, journalItems, protoItems);
      var days = normalizeDays(ideas.days, journalItems);
      renderMindMap(root, topics);
      renderIdeasJournalSection(root, topics, days, journalItems);
    }
  }

  if (typeof registerTab === 'function') {
    registerTab('journal', {
      render: render,
      onShow: onShow,
      onLive: onLive
    });
  }
})();

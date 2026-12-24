// Bilingual runtime for Self Runner Manager.
// English is the main/default language; Persian is fully available via the
// switcher. Choice persists in localStorage. Strings live in lang/en.js and
// lang/fa.js — no UI text is hardcoded in index.html.
(function () {
  var saved = null;
  try { saved = localStorage.getItem('rs-lang'); } catch (e) {}
  window.LANG = (saved === 'fa' || saved === 'en') ? saved : 'en';
  window.LOCALE = window.LANG === 'fa' ? 'fa-IR' : 'en-GB';
  window.tr = function (key) {
    var d = (window.I18N || {})[window.LANG] || {};
    if (d[key] != null) return d[key];
    var en = (window.I18N || {}).en || {};
    return en[key] != null ? en[key] : key;
  };
  function apply() {
    document.documentElement.lang = window.LANG;
    document.documentElement.dir = window.LANG === 'fa' ? 'rtl' : 'ltr';
    document.title = window.tr('k004');
    // Static placeholders {{kNNN}} in text nodes and attributes.
    var walker = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
    var nodes = [];
    while (walker.nextNode()) nodes.push(walker.currentNode);
    nodes.forEach(function (n) {
      if (n.nodeValue.indexOf('{{') >= 0)
        n.nodeValue = n.nodeValue.replace(/\{\{(k\d+)\}\}/g, function (_, k) { return window.tr(k); });
    });
    document.querySelectorAll('*').forEach(function (el) {
      for (var i = 0; i < el.attributes.length; i++) {
        var a = el.attributes[i];
        if (a.value.indexOf('{{') >= 0)
          a.value = a.value.replace(/\{\{(k\d+)\}\}/g, function (_, k) { return window.tr(k); });
      }
    });
    var btn = document.getElementById('langBtn');
    if (btn) btn.textContent = window.LANG === 'fa' ? 'English' : 'فارسی';
  }
  window.setLang = function (lang) {
    try { localStorage.setItem('rs-lang', lang); } catch (e) {}
    location.reload();
  };
  document.addEventListener('DOMContentLoaded', function () {
    apply();
    var btn = document.getElementById('langBtn');
    if (btn) btn.onclick = function () { window.setLang(window.LANG === 'fa' ? 'en' : 'fa'); };
  });
})();

(() => {
  'use strict';
  // Keep column order and duplicate labels. Never interpret database values as markup.
  window.RivomeshJsonView = (result, redacted) => {
    const hidden = new Set(result.redactedColumns);
    const rows = result.rows.map(row => row.map((value, i) => hidden.has(i) ? redacted : value));
    const content = document.createElement('pre');
    content.className = 'sql-cell-full';
    content.tabIndex = 0;
    content.textContent = JSON.stringify({columns:result.columns, rows}, null, 2);
    return content;
  };
})();

(() => {
  'use strict';
  const element = (tag, text) => {
    const node = document.createElement(tag);
    if (text != null) node.textContent = text;
    return node;
  };
  // Only expand complete JSON. Keep raw values when number parsing would alter the representation.
  function decode(value) {
    if (typeof value !== 'string' || value.length > 8192 || !/^\s*[{[]/.test(value)) return value;
    try {
      return JSON.parse(value, (key, item, context) => {
        if (typeof item === 'number' && (!Number.isSafeInteger(item) || Object.is(item,-0)
            || context?.source !== String(item))) throw new Error();
        return item;
      });
    } catch { return value; }
  }
  function branch(name, children) {
    const details = element('details');
    details.append(element('summary', name));
    details.ontoggle = () => {
      if (details.open && details.childElementCount === 1) details.append(children());
      if (!details.open) details.lastElementChild !== details.firstElementChild && details.lastElementChild.remove();
    };
    return details;
  }
  function field(key, value, depth=0) {
    if (value === null || typeof value !== 'object') return element('pre',key+' · '+JSON.stringify(value));
    const entries = Object.entries(value);
    if (depth >= 12 || entries.length > 128) return element('pre',key+' · '+JSON.stringify(value));
    return branch(key+' ('+entries.length+')', () => {
      const group = element('div');
      for (const [name, child] of entries) group.append(field(name,child,depth+1));
      return group;
    });
  }
  window.RivomeshTreeView = (result, redacted) => {
    const hidden = new Set(result.redactedColumns);
    const root = element('div');
    root.className = 'sql-document-tree';
    result.rows.forEach((row,index) => root.append(branch('#'+(index+1), () => {
      const group = element('div');
      row.forEach((value,i) => group.append(field(result.columns[i],hidden.has(i)?redacted:decode(value))));
      return group;
    })));
    return root;
  };
})();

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
            || context?.source !== String(item))) {
          if(!context?.source || !JSON.rawJSON)throw new Error();
          return JSON.rawJSON(context.source);
        }
        return item;
      });
    } catch { return value; }
  }
  function branch(name, children) {
    const details = element('details');
    details.append(element('summary', name));
    details.ontoggle = () => {
      if (details.open && details.childElementCount === 1) details.append(children());
      if (!details.open && details.lastElementChild !== details.firstElementChild) details.lastElementChild.remove();
    };
    return details;
  }
  function field(key, value, depth=0) {
    if (value === null || typeof value !== 'object' || JSON.isRawJSON?.(value)) return element('pre',key+' · '+JSON.stringify(value));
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

// A one-hop projection of the current result only. Identifiers stay as text.
window.RivomeshGraphView = (result, captions) => {
  if (result.redactedColumns?.length || result.truncatedCells?.length ||
      result.rows.length > 100 || !result.rows.length ||
      !result.rows.every(row => row.length === 3 && row.every(value =>
        typeof value === 'string' && value.length && value.length <= 128))) throw new Error('INVALID_GRAPH');
  const element = (tag, text) => {
    const item = document.createElement(tag);
    if (text !== undefined) item.textContent = text;
    return item;
  };
  const panel = element('section');
  const controls = element('div');
  controls.className = 'detail-actions';
  const neighbors = element('div');
  neighbors.setAttribute('aria-live', 'polite');
  panel.append(controls, element('p', captions.scope), neighbors);

  function picker(title, values, placeholder) {
    const label = element('label', title);
    const input = element('select');
    for (const value of values) {
      const option = element('option', value || placeholder);
      option.value = value;
      input.append(option);
    }
    input.addEventListener('change', draw);
    label.append(input);
    controls.append(label);
    return input;
  }
  const nodes = new Set(result.rows.flatMap(([src,,dst]) => [src,dst]));
  const select = picker(captions.focus, nodes);
  const relation = picker(captions.relation, new Set(['', ...result.rows.map(row => row[1])]), captions.all);
  const target = picker(captions.target, ['', ...nodes], captions.nearby);

  // Breadth-first search preserves opaque IDs and original edge order for equal-length paths.
  function shortest(rows, start, end) {
    const previous = new Map([[start,null]]);
    const queue = [start];
    for (const id of queue) {
      if (id === end) break;
      for (const row of rows) {
        if (row[0] !== id || previous.has(row[2])) continue;
        previous.set(row[2],row);
        queue.push(row[2]);
      }
    }
    if (!previous.has(end)) return null;
    const path = [];
    for (let id=end; id!==start; id=previous.get(id)[0]) path.push(previous.get(id));
    return path.reverse();
  }

  function draw() {
    neighbors.replaceChildren();
    const center = select.value;
    const edges = result.rows.filter(row => !relation.value || row[1] === relation.value);
    const visible = target.value ? shortest(edges,center,target.value)
      : edges.filter(([src,,dst]) => src === center || dst === center);
    if (!visible) {
      neighbors.append(element('p',captions.missing));
      return;
    }
    neighbors.append(element('p',(target.value ? captions.path : captions.nearby)+' · '+visible.length));
    for (const [src,edge,dst] of visible) {
      const line = element('div');
      line.className = 'detail-actions';
      const endpoint = id => {
        if (id === center) return element('strong', id);
        const button = element('button', id);
        button.type = 'button';
        button.className = 'quiet';
        button.addEventListener('click', () => {
          select.value = id;
          draw();
          select.focus();
        });
        return button;
      };
      line.append(endpoint(src),element('span',' → '+edge+' → '),endpoint(dst));
      neighbors.append(line);
    }
  }
  draw();
  return panel;
};

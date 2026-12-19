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

// Draws a leaderboard document as a table with DataTables.
//
// A document, `assets/data/leaderboard_<name>.json`, is what the leaderboard computation writes:
// its `columns`, each with the row fields it shows and its format, and its `rows`, ranked. The
// page calls `drawLeaderboard` with the document's address and what the site decides: where the
// table goes, its layout, which rows are tinted, which column names a team, and on the home page
// which columns are shown.
(function () {
  'use strict';

  const LOGO_DIR = '/assets/images/org_logos/';
  const ROW_TINT = '#fef0e6';

  const escapeHtml = (text) =>
    String(text ?? '')
      .replace(/&/g, '&amp;')
      .replace(/"/g, '&quot;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;');

  // Rounds as pandas does, so a cell shows what the leaderboard's CSV holds: the product with
  // 10^decimals rounded to the nearest whole number, to the even one when exactly halfway.
  function round(value, decimals) {
    const scale = 10 ** decimals;
    const scaled = value * scale;
    const floor = Math.floor(scaled);
    const rest = scaled - floor;
    let nearest = rest < 0.5 ? floor : rest > 0.5 ? floor + 1 : floor % 2 === 0 ? floor : floor + 1;
    if (nearest === 0 && scaled < 0) nearest = -0;
    return nearest / scale;
  }

  // An interval's bound as Python writes the rounded number, a small negative one as "-0.0".
  function bound(value) {
    const rounded = round(value, 1);
    return Object.is(rounded, -0) ? '-0.0' : rounded.toFixed(1);
  }

  // Two decimals as Python's format writes them: an exact half, which only the odd eighths are,
  // goes to the even hundredth, where `toFixed` would go up.
  function twoDecimals(value) {
    if (!Number.isInteger(value * 8) || Number.isInteger(value * 4)) return value.toFixed(2);
    const floor = Math.floor(value * 100);
    return ((floor % 2 === 0 ? floor : floor + 1) / 100).toFixed(2);
  }

  // A one-sided p-value read from its value to three decimals: the answer and the text shown.
  function significance(value) {
    if (value === null || value === undefined) return { answer: '—', p: '—' };
    const p = round(value, 3);
    return {
      answer: p < 0.01 ? 'Yes' : p < 0.1 ? 'Likely' : 'No',
      p: p < 0.001 ? '<0.001' : p < 0.01 ? '<0.01' : twoDecimals(p),
    };
  }

  const withTooltip = (tooltip, inner, style) =>
    `<span class="cell-tooltip" data-tooltip="${tooltip}" style="${style}">${inner}</span>`;

  // What each format gives DataTables for one cell: `cell(row, fields, use, column)` returns the
  // HTML for the `display` use, else the value the column sorts or searches by. A format that
  // shows two things searches both, two spaces apart, as DataTables joins a row's columns.
  const FORMATS = {
    integer: { className: 'dt-center', cell: (row, [field]) => row[field] },
    text: { cell: (row, [field]) => row[field] },
    logo: {
      className: 'dt-center',
      cell(row, [name, file], use, column) {
        if (use === 'filter' && column.searchFile) return `${row[name] ?? ''}  ${row[file] ?? ''}`;
        if (use !== 'display') return row[name];
        const tooltip = escapeHtml(row[name]);
        if (!row[file]) return withTooltip(tooltip, row[name], 'cursor:help');
        return withTooltip(
          tooltip,
          `<img src="${LOGO_DIR}${row[file]}" alt="${tooltip}" style="height:20px">`,
          'cursor:help; display:inline-flex; align-items:center;'
        );
      },
    },
    score_and_count: {
      cell(row, [score, count], use, column) {
        const shown = round(row[score], 1);
        if (column.count === false) return shown.toFixed(1);
        if (use === 'filter') return `${shown}  ${row[count]}`;
        if (use !== 'display') return shown;
        const n = Number(row[count]).toLocaleString();
        return `${shown.toFixed(1)} <span class="n-count">(${n})</span>`;
      },
    },
    interval: {
      orderable: false,
      cell: (row, [lower, upper]) => `[${bound(row[lower])}, ${bound(row[upper])}]`,
    },
    significance: {
      className: 'dt-center',
      orderable: false,
      cell(row, [field], use) {
        const { answer, p } = significance(row[field]);
        if (use === 'filter') return `${answer}  ${p}`;
        if (use !== 'display') return answer;
        return withTooltip('p-val: ' + p, answer, 'cursor:help');
      },
    },
  };

  const LAYOUTS = {
    // The Leaderboards page: every column, the anonymous teams behind a box, a score column's
    // first click showing the best first.
    full: {
      tableClass: 'display compact hover',
      anonymousBox: true,
      bestFirst: true,
      options: { pageLength: 25, search: { regex: true, smart: true } },
    },
    // The home page: the columns the page names, without the anonymous teams.
    compact: {
      tableClass: 'display stripe hover',
      anonymousBox: false,
      bestFirst: false,
      options: { pageLength: 10, pagingType: 'simple', autoWidth: false },
    },
  };

  const isAnonymous = (name) =>
    typeof name === 'string' && name.toLowerCase().trim().startsWith('anonymous');

  // The tables whose anonymous teams stay hidden until a box is ticked, by table id: the row
  // field with the team's name and the box's id. One search filter serves them all.
  const anonymousBoxes = {};
  let filterRegistered = false;
  function registerAnonymousFilter() {
    if (filterRegistered) return;
    filterRegistered = true;
    $.fn.dataTable.ext.search.push(function (settings, _data, _index, row) {
      const rule = anonymousBoxes[settings.nTable.id];
      if (!rule || document.getElementById(rule.box)?.checked) return true;
      return !isAnonymous(row[rule.field]);
    });
  }

  // Each document is fetched once a page; a failed fetch is tried again on the next call.
  const documents = {};
  function load(url) {
    if (!documents[url]) {
      documents[url] = fetch(url).then((response) => {
        if (!response.ok) throw new Error(`${url}: ${response.status}`);
        return response.json();
      });
      documents[url].catch(() => delete documents[url]);
    }
    return documents[url];
  }

  // The last call for a container wins, so a document that arrives late does not draw over it.
  const latest = {};

  // Draws the document at `options.document` into `options.container`. The options:
  //   container          selector of the element the table goes into
  //   document           the document's address
  //   lastUpdated        the date shown under the table
  //   idSuffix           appended to the ids of the table, the box and its wrapper
  //   layout             'full', the default, or 'compact'
  //   columns            the columns shown, each {key, label, width, count} with all but `key`
  //                      optional, `count: false` showing a score alone; all of them if left out
  //   anonymousColumn    key of the column whose name marks an anonymous team
  //   highlight          {column, values}: the rows tinted, by that column's text
  //   searchLogoFilesOf  key of a logo column whose file names a search also matches
  window.drawLeaderboard = function (options) {
    const call = (latest[options.container] = {});
    return load(options.document)
      .then((doc) => {
        if (latest[options.container] === call) draw(doc, options);
      })
      .catch((error) => console.error('The leaderboard could not be drawn.', error));
  };

  function draw(doc, options) {
    const layout = LAYOUTS[options.layout || 'full'];
    const byKey = Object.fromEntries(doc.columns.map((column) => [column.key, column]));
    const chosen = options.columns || doc.columns.map((column) => ({ key: column.key }));
    const columns = chosen.map((choice) => ({
      ...byKey[choice.key],
      ...choice,
      searchFile: choice.key === options.searchLogoFilesOf,
    }));
    const suffix = options.idSuffix || '';
    const tableId = 'lb' + suffix;
    const boxId = 'show-anonymous' + suffix;
    const anonymousField = options.anonymousColumn && byKey[options.anonymousColumn].fields[0];
    const highlightField = options.highlight && byKey[options.highlight.column].fields[0];

    let rows = doc.rows;
    let box = '';
    if (anonymousField && layout.anonymousBox) {
      registerAnonymousFilter();
      anonymousBoxes[tableId] = { field: anonymousField, box: boxId };
      box = `
        <div id="anon-toggle${suffix}" style="margin-bottom:8px; display:flex; align-items:center; gap:6px;">
          <input type="checkbox" id="${boxId}" aria-label="Show anonymous teams">
          <label for="${boxId}" style="margin:0; cursor:pointer;">Show anonymous teams</label>
        </div>`;
    } else if (anonymousField) {
      rows = rows.filter((row) => !isAnonymous(row[anonymousField]));
    }

    // Labels and tooltips go in as HTML: the tooltips hold line breaks.
    const heads = columns.map((column) =>
      column.tooltip
        ? `<th class="column-header-tooltip" data-tooltip="${column.label}">${column.label}</th>`
        : `<th>${column.label}</th>`
    );
    $(options.container).html(`${box}
      <table id="${tableId}" class="${layout.tableClass}" style="width:100%">
        <thead><tr>${heads.join('')}</tr></thead>
      </table>`);

    const definitions = columns.map((column) => {
      const format = FORMATS[column.format] || FORMATS.text;
      const definition = {
        data: null,
        title: column.label,
        render: (_data, use, row) => format.cell(row, column.fields, use, column),
      };
      if (format.className) definition.className = format.className;
      if (format.orderable === false) definition.orderable = false;
      if (layout.bestFirst && column.lower_is_better === false) {
        definition.orderSequence = ['desc', 'asc'];
      }
      if (column.width) definition.width = column.width;
      return definition;
    });
    // The rows come ranked by the ranking column as shown, so sorting by it keeps their order.
    const ranking = columns.findIndex((column) => column.ranking);
    const order = ranking < 0 ? [] : [[ranking, columns[ranking].lower_is_better ? 'asc' : 'desc']];

    const table = $('#' + tableId).DataTable({
      data: rows,
      columns: definitions,
      order: order,
      lengthMenu: [[10, 25, 50, 100, -1], [10, 25, 50, 100, 'All']],
      paging: true,
      info: true,
      dom: '<"top"lfr>t<"bottom"<"info-pagination-wrapper"ip>>',
      responsive: true,
      ...layout.options,
      createdRow: function (tr, row) {
        if (highlightField && options.highlight.values.includes(row[highlightField])) {
          $(tr).css('background-color', ROW_TINT);
        }
      },
      infoCallback: function (_settings, _start, _end, _max, _total, pre) {
        return pre + '<br>last updated ' + options.lastUpdated;
      },
    });

    if (box) {
      $('#' + boxId).on('change', () => table.draw());
      // Drawn again once the box is bound, or the responsive extension leaves the last row of the
      // first page without its `tabindex`.
      table.draw();
    }

    // tooltip-init.js shows a header's tooltip from this map, by the header's `data-tooltip`.
    window.tooltipContent = Object.fromEntries(
      columns.filter((column) => column.tooltip).map((column) => [column.label, column.tooltip])
    );
    table.on('draw.dt', () => initializeTooltips());
    initializeTooltips();
  }
})();

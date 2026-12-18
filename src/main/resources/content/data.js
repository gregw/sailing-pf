function renderJsonTree(val, depth) {
    if (val === null) return '<span class="jt-null">null</span>';
    const t = typeof val;
    if (t === 'boolean') return `<span class="jt-bool">${val}</span>`;
    if (t === 'number')  return `<span class="jt-num">${val}</span>`;
    if (t === 'string')  return `<span class="jt-str">"${esc(val)}"</span>`;
    if (Array.isArray(val)) {
        if (val.length === 0) return '<span class="jt-punct">[]</span>';
        const rows = val.map(v => `<div class="jt-row">${renderJsonTree(v, depth + 1)}</div>`).join('');
        return `<details><summary class="jt-sum">[ ${val.length} ]</summary><div class="jt-body">${rows}</div></details>`;
    }
    if (t === 'object') {
        const keys = Object.keys(val);
        if (keys.length === 0) return '<span class="jt-punct">{}</span>';
        const preview = keys.slice(0, 4).map(k => esc(k)).join(', ') + (keys.length > 4 ? ', …' : '');
        const rows = keys.map(k =>
            `<div class="jt-row"><span class="jt-key">${esc(k)}</span>: ${renderJsonTree(val[k], depth + 1)}</div>`
        ).join('');
        return `<details><summary class="jt-sum">{ ${preview} }</summary><div class="jt-body">${rows}</div></details>`;
    }
    return esc(String(val));
}

function renderRawJson(data) {
    if (!data) return '';
    return `<details class="raw-json-outer"><summary>Raw record</summary><div class="json-tree">${renderJsonTree(data, 0)}</div></details>`;
}

function weightColor(w) {
    const cw = Math.min(w ?? 0, 1);
    if (cw >= 0.5) {
        // Medium gray at 0.5 → bright green at 1.0
        const t = (cw - 0.5) * 2;
        return `rgb(${Math.round(120*(1-t))},${Math.round(120+40*t)},${Math.round(120*(1-t))})`;
    } else {
        // Bright red at 0 → medium gray at 0.5
        const t = cw * 2;
        return `rgb(${Math.round(220-100*t)},${Math.round(30+90*t)},${Math.round(30+90*t)})`;
    }
}

function weightLabel(w) {
    if (w == null) return 'No data';
    if (w >= 0.85) return `Weight: ${w.toFixed(2)} — high confidence`;
    if (w >= 0.6)  return `Weight: ${w.toFixed(2)} — moderate confidence`;
    if (w >= 0.35) return `Weight: ${w.toFixed(2)} — low confidence`;
    return `Weight: ${w.toFixed(2)} — very low confidence`;
}

function weightSpan(value, formattedValue, w) {
    return `<span style="color:${weightColor(w)}" title="${weightLabel(w)}">${formattedValue}</span>`;
}

/**
 * Returns the display bits for a club reference: short name for text, full tooltip,
 * and whether the referenced club is marked excluded. `item.clubShortName`, `clubLongName`
 * and `clubExcluded` are provided by the server on every listing row that carries a clubId.
 */
function clubDisplay(item) {
    const id    = item.clubId || '';
    const short = item.clubShortName || id;
    const long  = item.clubLongName || '';
    const title = id ? (id + (long ? ' — ' + long : '')) : '';
    return { id, short, title, excluded: !!item.clubExcluded };
}

/**
 * Cross-page navigation. Builds a URL like `<entity>.html?<params>` and navigates.
 * Used by row "action" cells that link to a different entity's page.
 */
function gotoEntity(entity, params) {
    const usp = new URLSearchParams();
    Object.entries(params || {}).forEach(([k, v]) => {
        if (v != null) usp.set(k, v);
    });
    const qs = usp.toString();
    window.location.href = entity + '.html' + (qs ? '?' + qs : '');
}

/** Click a club cell to open the Clubs page searched for that one club. */
function openClubTab(item) {
    const id = item.clubId;
    if (!id) return;
    gotoEntity('clubs', {q: id});
}

/** Shared Club action column used on boats / series / races tabs. */
/**
 * ⚠ shown after the tick box of a club with no current results feed (no SailSys or TopYacht
 * for this year — see Club.hasCurrentFeed). The hover tip explains (info-btn tooltip);
 * clicking it selects just this club and opens its Edit / Request edit form.
 */
function noFeedAlert(item) {
    const year = new Date().getFullYear();
    const span = document.createElement('span');
    span.className = 'info-btn feed-alert';
    span.textContent = '⚠';
    span.dataset.tip = `No current results feed: this club has no SailSys or TopYacht feed for ${year}, `
        + 'so its data is historic only. Click to request an edit adding its SailSys or TopYacht '
        + 'feed to make it live.';
    span.onclick = (e) => {
        e.stopPropagation();
        selectOnly('clubs', item);
        showEditClubPanel();
        document.getElementById('edit-panel-clubs').scrollIntoView({behavior: 'smooth', block: 'nearest'});
    };
    return span;
}

function clubColumn(anchor, sortKey) {
    return {
        label: 'Club', type: 'action', anchor, sortKey,
        tip: 'Home club (short name). Click to see this club on the Clubs tab; hover for id and full name.',
        render:   item => clubDisplay(item).short,
        title:    item => clubDisplay(item).title,
        btnClass: item => clubDisplay(item).excluded ? 'excluded-link' : '',
        action:   item => openClubTab(item)
    };
}

/** Build a single inline link button for a club entry from `clubNames`. */
function clubLinkButton(entry) {
    const id = entry.id || '';
    const short = entry.shortName || id;
    const long = entry.longName || '';
    const title = id ? (id + (long ? ' — ' + long : '')) : '';
    const btn = document.createElement('button');
    btn.className = 'link-btn' + (entry.excluded ? ' excluded-link' : '');
    btn.textContent = short;
    if (title) btn.title = title;
    btn.onclick = (e) => {
        e.stopPropagation();
        if (id) gotoEntity('clubs', {q: id});
    };
    return btn;
}

/**
 * Club action column for the boats tab — renders all of a boat's clubs as a
 * comma-separated list of links when there are 2 or more, falling back to the
 * standard single-club rendering otherwise. Sorts by the primary clubId.
 */
function boatsClubColumn() {
    return {
        label: 'Club', type: 'action', anchor: 'col-boat-club', sortKey: 'clubId',
        tip: 'Home club(s). Click a club to see it on the Clubs tab; hover for id and full name.',
        customCell: (td, item) => {
            const clubs = Array.isArray(item.clubNames) ? item.clubNames : [];
            if (clubs.length <= 1) {
                const d = clubDisplay(item);
                if (!d.short) return;
                const btn = document.createElement('button');
                btn.className = 'link-btn' + (d.excluded ? ' excluded-link' : '');
                btn.textContent = d.short;
                if (d.title) btn.title = d.title;
                btn.onclick = (e) => {
                    e.stopPropagation();
                    openClubTab(item);
                };
                td.appendChild(btn);
                return;
            }
            clubs.forEach((c, i) => {
                if (i > 0) td.appendChild(document.createTextNode(', '));
                td.appendChild(clubLinkButton(c));
            });
        }
    };
}

const COLUMNS = {
    boats: [
        { label: 'ID',     key: 'id',     anchor: 'col-boat-id',      tip: 'Unique boat identifier derived from sail number, name and design.', cls: 'id-col' },
        { label: 'Sail',   key: 'sailNumber', anchor: 'col-boat-sail', tip: 'Sail number as recorded in source data (SailSys / TopYacht).' },
        { label: 'Name',   key: 'name',   anchor: 'col-boat-name',     tip: 'Boat name as recorded in source data.', cls: 'id-col' },
        { label: 'Design', type: 'action', sortKey: 'designId', anchor: 'col-boat-design', cls: 'id-col',
          tip: 'Design (class) identifier; click to search for this design in the designs tab. "(OD)" marks a one-design class, "(no spin)" a design that cannot fly a spinnaker, and "(modified)" a boat modified from its design.',
          render:   item => item.designId ? item.designId + (item.designFlags || '') : '',
          btnClass: item => [
              item.designExcluded ? 'excluded-link' : '',
              item.designIgnored  ? 'ignored-link'  : ''
          ].filter(Boolean).join(' '),
          designProfile: item => item.designId,
          action: item => {
              if (!item.designId) return;
              gotoEntity('designs', {q: item.designId});
          } },
        { label: 'RF',  anchor: 'col-boat-rf', sortKey: 'spinRef',
          tip: 'Reference Factor for the selected variant — IRC-equivalent handicap derived from certificates or median performance. Comparable to IRC ratings (TCC) of {targetYearPhrase}. Colour: green = high confidence, red = low.',
          render: item => {
              const v = boatVariant === 'nonSpin' ? item.nonSpinRef
                      : boatVariant === 'twoHanded' ? item.twoHandedRef : item.spinRef;
              return v && v.value != null
                  ? weightSpan(v.value, v.value.toFixed(4), v.weight)
                  : '<span style="color:#bbb">—</span>';
          } },
        { label: 'PF', anchor: 'col-boat-pf', sortKey: 'pf',
          tip: 'Performance Factor for the selected variant — back-calculated time correction factor optimized over this boat\'s racing history. Comparable to IRC ratings (TCC) of {targetYearPhrase}. Colour: green = high confidence, red = low.',
          render: item => {
              const v = boatVariant === 'nonSpin' ? item.pfNonSpin
                      : boatVariant === 'twoHanded' ? item.pfTwoHanded : item.pf;
              return v && v.value != null
                  ? weightSpan(v.value, v.value.toFixed(4), v.weight)
                  : '<span style="color:#bbb">—</span>';
          } },
        { label: 'PP', key: 'profile', sortKey: 'profile', anchor: 'col-boat-profile',
            tip: 'Performance profile score — fleet-relative percentile polygon area across Frequency, Diversity, Consistency, NonChaotic, Stability and Results spokes (last 24 months).',
          render: v => v != null ? v.toFixed(3) : '<span style="color:#bbb">—</span>' },
        boatsClubColumn(),
        { label: 'Finishes', type: 'action', sortKey: 'finishes', anchor: 'col-boat-finishes',
          tip: 'Number of recorded finishes; click to view this boat\'s races.',
          render: item => item.finishes ? String(item.finishes) : '',
            action: item => gotoEntity('races', {
                boatId: item.id,
                label: 'Races for ' + (item.name || item.id)
            })
        },
        { label: 'Last Raced', key: 'lastRaced', sortKey: 'lastRaced', anchor: 'col-boat-last-raced',
          tip: 'Date of the last race this boat (or, on a former name\'s row, that name) finished.',
          render: v => v ? esc(v) : '<span style="color:#bbb">—</span>' },
    ],
    designs: [
        { label: 'ID',     sortKey: 'id',           anchor: 'col-design-id',     tip: 'Unique design identifier (normalised class name).', cls: 'id-col',
          render: item => {
              const text = esc(item.id != null ? String(item.id) : '');
              return /modified|custom/i.test(item.id || '') ? `<span style="text-decoration:line-through">${text}</span>` : text;
          } },
        { label: 'Name',   sortKey: 'canonicalName', anchor: 'col-design-name',   tip: 'Canonical design name used in all reports. "(OD)" marks a one-design class and "(no spin)" a design that cannot fly a spinnaker.',
          render: item => {
              const text = esc(item.canonicalName != null ? String(item.canonicalName) : '');
              const flags = esc(item.flags || '');
              return /modified|custom/i.test(item.id || '') ? `<span style="text-decoration:line-through">${text}</span>${flags}` : text + flags;
          } },
        {
            label: 'RF Spin', key: 'spinRef', anchor: 'col-design-rf-spin',
            tip: 'Reference Factor for spinnaker sailing. Comparable to IRC ratings (TCC) of {targetYearPhrase}. Color indicates confidence: green = high, red = low.',
          render: v => v && v.value != null
            ? weightSpan(v.value, v.value.toFixed(4), v.weight)
            : '<span style="color:#bbb">—</span>' },
        {
            label: 'RF No-Spin', key: 'nonSpinRef', anchor: 'col-design-rf-nospin',
            tip: 'Reference Factor for non-spinnaker sailing. Comparable to IRC ratings (TCC) of {targetYearPhrase}. Color indicates confidence: green = high, red = low.',
            render: v => v && v.value != null
                ? weightSpan(v.value, v.value.toFixed(4), v.weight)
                : '<span style="color:#bbb">—</span>'
        },
        {
            label: 'RF 2-Handed', key: 'twoHandedRef', anchor: 'col-design-rf-2handed',
            tip: 'Reference Factor for two-handed sailing. Comparable to IRC ratings (TCC) of {targetYearPhrase}. Color indicates confidence: green = high, red = low.',
            render: v => v && v.value != null
                ? weightSpan(v.value, v.value.toFixed(4), v.weight)
            : '<span style="color:#bbb">—</span>' },
        { label: 'Year', type: 'action', sortKey: 'year', anchor: 'col-design-year',
          tip: 'The design year: set on the design edit form, or else the earliest ORC certificate age date of the design\'s boats (hover for which). Used by the design profile\'s Modern spoke.',
          render: item => item.year != null ? String(item.year) : '',
          title: item => item.yearSource || null },
        { label: 'DP', key: 'profile', sortKey: 'profile', anchor: 'col-design-profile',
            tip: 'Design profile score — percentile polygon area, among designs with at least 3 active boats, across Quantity, Ubiquity, Frequency, Results, Consistency and Modern spokes (last 24 months).',
          render: v => v != null ? v.toFixed(3) : '<span style="color:#bbb">—</span>' },
        { label: 'Boats',  type: 'action', sortKey: 'boats', anchor: 'col-design-boats',
          tip: 'Number of boats of this design; click to show these boats in the boats table.',
          render: item => item.boats ? String(item.boats) : '',
            action: item => gotoEntity('boats', {
                designId: item.id,
                label: 'Boats of design ' + (item.canonicalName || item.id)
            })
        },
    ],
    clubs: [
        { label: 'ID',        key: 'id',        anchor: 'col-club-id',    tip: 'Club identifier (website domain).', cls: 'id-col' },
        { label: 'Short',     key: 'shortName', anchor: 'col-club-short', tip: 'Short name used in source data.' },
        { label: 'Name',      key: 'longName',  anchor: 'col-club-name',  tip: 'Full club name.' },
        { label: 'State',     key: 'state',     anchor: 'col-club-state', tip: 'Australian state or territory.' },
        { label: 'Boats',     type: 'action', sortKey: 'boats', anchor: 'col-club-boats',
          tip: 'Number of boats registered at this club; click to show these boats in the boats table.',
          render: item => item.boats != null ? String(item.boats) : '',
            action: item => gotoEntity('boats', {
                clubId: item.id,
                label: 'Boats at ' + (item.shortName || item.id)
            })
        },
        { label: 'Series',    type: 'action', sortKey: 'series', anchor: 'col-club-series',
          tip: 'Number of series run by this club; click to show these series in the series table.',
          render: item => item.series != null ? String(item.series) : '',
            action: item => gotoEntity('series', {
                clubId: item.id,
                label: 'Series at ' + (item.shortName || item.id)
            })
        },
        { label: 'Races',     type: 'action', sortKey: 'races', anchor: 'col-club-races',
          tip: 'Number of races imported from this club; click to show these races in the races table.',
          render: item => item.races != null ? String(item.races) : '',
            action: item => gotoEntity('races', {
                clubId: item.id,
                label: 'Races at ' + (item.shortName || item.id)
            })
        },
    ],
    series: [
        clubColumn('col-series-club', 'club'),
        { label: 'Name',      key: 'name',      anchor: 'col-series-name',    tip: 'Series name.', cls: 'id-col' },
        { label: 'Type',      sortKey: 'seriesTypeSort', anchor: 'col-series-type',
          tip: 'Spin, NS (non-spinnaker), 2H (two-handed), Mixed or unknown. NS makes every finisher NS; ' +
              'Spin makes every finisher spin except two-handed divisions; 2H makes spin entries 2H. ' +
              'Mixed and unknown keep each entry\'s own flag. Italic = derived from the series name, not set. ' +
              'When filtering for Unknown, the bracket shows what the entries actually are.',
          render: item => {
              let label = esc(SERIES_TYPE_LABELS[item.seriesType] || item.seriesType || '');
              if (item.seriesType === 'unknown' && item.entriesType)
                  label = 'unknown(' + esc(SERIES_TYPE_LABELS[item.entriesType]) + ')';
              return item.seriesTypeSet ? label : `<i>${label}</i>`;
          }
        },
        {
            label: 'First',
            key: 'firstDate',
            anchor: 'col-series-first',
            tip: 'Date of the first race in this series.',
            cls: 'date-col'
        },
        {
            label: 'Last',
            key: 'lastDate',
            anchor: 'col-series-last',
            tip: 'Date of the last race in this series.',
            cls: 'date-col'
        },
        { label: 'Races',     type: 'action', sortKey: 'races', anchor: 'col-series-races',
          tip: 'Number of races in this series; click to show these races in the races table.',
          render: item => item.races != null ? String(item.races) : '',
            action: item => gotoEntity('races', {
                seriesId: item.id,
                label: 'Series: ' + (item.name || item.id)
            })
        },
    ],
    races: [
        { label: 'ID',        key: 'id',        anchor: 'col-race-id',        tip: 'Unique race identifier: clubId–date–number.', cls: 'id-col' },
        {label: 'Date', key: 'date', anchor: 'col-race-date', tip: 'Race date.', cls: 'date-col'},
        clubColumn('col-race-club', 'clubId'),
        { label: 'Series',    type: 'action', sortKey: 'seriesName', anchor: 'col-race-series',
          tip: 'Series this race belongs to; click to jump to it on the Series tab.',
          render:   item => item.seriesName || '',
          btnClass: item => item.seriesExcluded ? 'excluded-link' : '',
          action: item => {
              if (!item.seriesId) return;
              gotoEntity('series', {id: item.seriesId});
          } },
        { label: 'Race',      key: 'name',      anchor: 'col-race-name',      tip: 'Race name or number within the series.' },
        { label: 'Finishers', key: 'finishers',    anchor: 'col-race-finishers',   tip: 'Total finishers across all divisions in this race.' },
    ],
};

const BOAT_VARIANT_KEY = 'pf.ctrl.boat-variant';
let boatVariant = sessionStorage.getItem(BOAT_VARIANT_KEY) || 'spin';

function applyBoatVariantColumns() {
    const rfCol = COLUMNS.boats.find(c => c.anchor === 'col-boat-rf');
    const pfCol = COLUMNS.boats.find(c => c.anchor === 'col-boat-pf');
    if (rfCol) rfCol.sortKey = boatVariant === 'nonSpin' ? 'nonSpinRef' : boatVariant === 'twoHanded' ? 'twoHandedRef' : 'spinRef';
    if (pfCol) pfCol.sortKey = boatVariant === 'nonSpin' ? 'pfNonSpin' : boatVariant === 'twoHanded' ? 'pfTwoHanded' : 'pf';
}

applyBoatVariantColumns();

// ---- Division-chart "From 0" state (shared across races + series tabs) ----
// Persisted in sessionStorage so switching divisions/tabs keeps the same preference.
const DIV_CHART_X_KEY = 'pf.divChart.xFromZero';
const DIV_CHART_Y_KEY = 'pf.divChart.yFromZero';
const DIV_X_CHECKBOX_IDS = ['race-x-from-zero', 'series-x-from-zero'];
const DIV_Y_CHECKBOX_IDS = ['race-y-from-zero', 'series-y-from-zero'];

function getDivChartXFromZero() {
    const v = sessionStorage.getItem(DIV_CHART_X_KEY);
    return v === null ? false : v === 'true';   // default: X not ticked
}
function getDivChartYFromZero() {
    const v = sessionStorage.getItem(DIV_CHART_Y_KEY);
    return v === null ? true : v === 'true';    // default: Y ticked
}
function setDivChartXFromZero(on) {
    sessionStorage.setItem(DIV_CHART_X_KEY, String(!!on));
    DIV_X_CHECKBOX_IDS.forEach(id => {
        const el = document.getElementById(id);
        if (el) el.checked = !!on;
    });
}
function setDivChartYFromZero(on) {
    sessionStorage.setItem(DIV_CHART_Y_KEY, String(!!on));
    DIV_Y_CHECKBOX_IDS.forEach(id => {
        const el = document.getElementById(id);
        if (el) el.checked = !!on;
    });
}
/** Re-renders whichever division chart is currently visible (races or series tab). */
function reRenderActiveDivisionChart() {
    if (state.activeTab === 'races') onRaceDivisionChange();
    else if (state.activeTab === 'series') onSeriesDivisionChange();
}
function onDivChartXFromZeroChange(cb) {
    setDivChartXFromZero(cb.checked);
    reRenderActiveDivisionChart();
}
function onDivChartYFromZeroChange(cb) {
    setDivChartYFromZero(cb.checked);
    reRenderActiveDivisionChart();
}

// ---- Division-chart "Invert axes" (shared across races + series tabs) ----
// Ticked (the default): both axes reversed, so faster boats are on the right and better
// (shorter) times at the top.
const DIV_CHART_INVERT_KEY = 'pf.divChart.invertAxes';
const DIV_INVERT_CHECKBOX_IDS = ['race-invert-axes', 'series-invert-axes'];

function getDivChartInvert() {
    const v = sessionStorage.getItem(DIV_CHART_INVERT_KEY);
    return v === null ? true : v === 'true';    // default: ticked
}
function onDivChartInvertChange(cb) {
    sessionStorage.setItem(DIV_CHART_INVERT_KEY, String(!!cb.checked));
    DIV_INVERT_CHECKBOX_IDS.forEach(id => {
        const el = document.getElementById(id);
        if (el) el.checked = !!cb.checked;
    });
    reRenderActiveDivisionChart();
}
/** Plotly autorange for a division-chart axis: reversed when inverting. */
function divChartAutorange() {
    return getDivChartInvert() ? 'reversed' : true;
}

function setBoatVariant(v) {
    boatVariant = v;
    sessionStorage.setItem(BOAT_VARIANT_KEY, v);
    applyBoatVariantColumns();
    loadList('boats', 0);
}

// Session-persisted per-page search terms ("as if just typed").
// Cleared only by the [×] button next to the search field, or by an inbound URL
// that names a specific item to display.
const SEARCH_KEY_PREFIX = 'pf.search.';
const TAB_ENTITIES = ['clubs', 'boats', 'designs', 'series', 'races'];

function loadPersistedSearches() {
    const out = {};
    TAB_ENTITIES.forEach(e => out[e] = sessionStorage.getItem(SEARCH_KEY_PREFIX + e) || '');
    return out;
}

const state = {
    pages:    { boats: 0, designs: 0, clubs: 0, races: 0, series: 0 },
    sort:     { boats: 'profile', designs: 'profile', clubs: 'shortName', races: 'date', series: 'firstDate' },
    dir:      { boats: 'desc', designs: 'desc', clubs: 'asc', races: 'desc', series: 'desc' },
    pageSize: 50,
    hasMore:  { boats: false, designs: false, clubs: false, races: false, series: false },
    loading:  { boats: false, designs: false, clubs: false, races: false, series: false },
    totals:   { boats: 0, designs: 0, clubs: 0, races: 0, series: 0 },
    searchTimers: {},
    searches: loadPersistedSearches(),  // per-tab search terms, persisted across navigation
    activeTab: window.PF_ENTITY || 'boats',
    selected:     { boats: new Set(), designs: new Set(), clubs: new Set(), series: new Set(), races: new Set() },   // IDs of checked rows
    selectedData: { boats: new Map(), designs: new Map(), clubs: new Map(), series: new Map(), races: new Map() },   // id → item for action panel
    filter: { boats: null, designs: null, clubs: null, races: null, series: null },
    raceItems:       [],   // current page's race rows for prev/next navigation
    currentRaceIdx:  -1,   // index into raceItems of the currently shown race
    // Prev/Next through the loaded rows (boats and designs pages): entity → rows, and the
    // index of the row whose detail is shown
    navItems: {boats: [], designs: []},
    navIdx:   {boats: -1, designs: -1},
    lastDetailBoat:  null, // most recently loaded boat detail (for edit panel)
};

let currentDivRaceId = null;
// Race-division-chart toggles — persisted in sessionStorage so they survive tab
// switches and page reloads within a session. Defaults: Elapsed on, the rest off.
// PF / RF / per-set Allocated visibility now live in the handicap-calc table headers,
// not as separate checkboxes here.
const RACE_ELAPSED_KEY = 'pf.divChart.showElapsed';
const RACE_ERR_KEY   = 'pf.divChart.showErrorBars';
const RACE_TREND_KEY = 'pf.divChart.showTrend';
// Shared x-axis factor selection across races + series tab division charts.
const DIV_XFACTOR_KEY = 'pf.divChart.xFactor';
const DIV_XFACTOR_SELECT_IDS = ['race-div-xfactor', 'series-div-xfactor'];
function sessionBool(key, dflt) {
    const v = sessionStorage.getItem(key);
    return v === null ? dflt : v === 'true';
}

let showRaceElapsed = sessionBool(RACE_ELAPSED_KEY, true);
let showRaceErrorBars = sessionBool(RACE_ERR_KEY,   false);
let showRaceTrendLine = sessionBool(RACE_TREND_KEY, false);
const SERIES_TREND_KEY = 'pf.divChart.seriesTrend';
let showSeriesTrend = sessionBool(SERIES_TREND_KEY, false);
const SERIES_ELAPSED_KEY = 'pf.divChart.seriesShowElapsed';
let showSeriesElapsed = sessionBool(SERIES_ELAPSED_KEY, false);
// Shared between race-division and series charts; default off so the plot area stays
// constant in height as the user flips between divisions.
const SHOW_LEGEND_KEY = 'pf.divChart.showLegend';
let showLegend = sessionBool(SHOW_LEGEND_KEY, false);
let preferredDivision = null;
let pendingSeriesDivision = null;   // division named by a share link, for the next series chart
let divXFactor = sessionStorage.getItem(DIV_XFACTOR_KEY) || '---';
let lastRaceDivData = null;

function isWriteAllowed() { return window.pfAuth?.authenticated; }

// Initialise this page for its single entity (set by window.PF_ENTITY in each HTML).
// Foreign-entity navigation goes through gotoEntity() — a real page load — not this.
function initEntityPage(entity) {
    state.activeTab = entity;

    // Restore session-persisted filter checkboxes + select before the first loadList
    // reads them. Same-concept checkboxes across the five browse pages share keys
    // ('show-excluded', 'hide-empty') so e.g. ticking it on /boats keeps it ticked
    // when you navigate to /designs. Singletons keep their own ids.
    persistControl('show-excluded-' + entity, {key: 'show-excluded', onChange: () => doSearch(entity)});
    persistControl('hide-empty-' + entity, {key: 'hide-empty', onChange: () => doSearch(entity)});
    persistControl('exclude-empty-series', {onChange: () => doSearch('series')});
    persistControl('series-type-filter', {onChange: () => doSearch('series')});
    persistControl('filter-dupes', {onChange: () => doSearch('boats')});
    const variantSel = document.getElementById('boat-variant');
    if (variantSel) variantSel.value = boatVariant;  // boatVariant already restored from sessionStorage

    const q = document.getElementById('q-' + entity);
    if (q && state.searches[entity] !== undefined) q.value = state.searches[entity];
    updateFilterBanner(entity);
    updateFilterControls(entity);
    loadList(entity, 0);
}

function setFilter(entity, param, value, label) {
    state.filter[entity] = { param, value, label };
    state.searches[entity] = '';   // navigation filter clears any persistent search
    sessionStorage.removeItem(SEARCH_KEY_PREFIX + entity);
    state.pages[entity] = 0;
    const q = document.getElementById('q-' + entity);
    if (q) q.value = '';
    updateFilterBanner(entity);
    updateFilterControls(entity);
    loadList(entity, 0);
}

function clearFilter(entity) {
    state.filter[entity] = null;
    updateFilterBanner(entity);
    updateFilterControls(entity);
    loadList(entity, 0);
}

function updateFilterBanner(entity) {
    const f   = state.filter[entity];
    const div = document.getElementById('filter-banner-' + entity);
    if (!div) return;
    if (!f) { div.style.display = 'none'; return; }
    div.style.display = '';
    div.innerHTML = esc(f.label) +
        ` <button onclick="clearFilter('${entity}')">× clear</button>`;
}

function updateFilterControls(entity) {
    const active = !!state.filter[entity];
    ['exclude-empty-' + entity, 'filter-dupes'].forEach(id => {
        const el = document.getElementById(id);
        if (el) {
            el.disabled = active;
            if (el.parentElement) el.parentElement.style.opacity = active ? '0.4' : '';
        }
    });
}

function debounceSearch(entity) {
    const q = document.getElementById('q-' + entity);
    if (q) {
        state.searches[entity] = q.value;
        sessionStorage.setItem(SEARCH_KEY_PREFIX + entity, q.value);
    }
    clearTimeout(state.searchTimers[entity]);
    state.searchTimers[entity] = setTimeout(() => doSearch(entity), 300);
}

function doSearch(entity) {
    state.pages[entity] = 0;
    document.getElementById('detail-' + entity)?.classList.remove('visible');
    loadList(entity, 0);
}

function clearSearch(entity) {
    state.searches[entity] = '';
    sessionStorage.removeItem(SEARCH_KEY_PREFIX + entity);
    const q = document.getElementById('q-' + entity);
    if (q) q.value = '';
    doSearch(entity);
}

async function loadList(entity, page) {
    if (state.loading[entity]) return;
    state.loading[entity] = true;
    state.pages[entity] = page;
    const q    = document.getElementById('q-' + entity).value;
    const sort = state.sort[entity];
    const dir  = state.dir[entity];
    let url = `/api/${entity}?page=${page}&size=${state.pageSize}&q=${encodeURIComponent(q)}&sort=${sort}&dir=${dir}`;
    const f = state.filter[entity];
    if (f) url += `&${f.param}=${encodeURIComponent(f.value)}`;
    if (entity === 'boats' && !f) {
        const dupeSel = document.getElementById('filter-dupes');
        if (dupeSel && dupeSel.value) url += '&dupeFilter=' + encodeURIComponent(dupeSel.value);
    }
    const showExcludedEl = document.getElementById('show-excluded-' + entity);
    if (showExcludedEl && showExcludedEl.checked) url += '&showExcluded=true';
    const hideEmptyEl = document.getElementById('hide-empty-' + entity);
    if (hideEmptyEl && hideEmptyEl.checked) url += '&hideEmpty=true';
    const excludeEmptyEl = document.getElementById('exclude-empty-' + entity);
    if (!f && excludeEmptyEl && excludeEmptyEl.checked) url += '&excludeEmpty=true';
    const seriesTypeEl = entity === 'series' ? document.getElementById('series-type-filter') : null;
    // Applies alongside a club (or other) filter — the server combines them.
    if (seriesTypeEl && seriesTypeEl.value) url += '&type=' + encodeURIComponent(seriesTypeEl.value);
    const data = await fetchJson(url);
    state.loading[entity] = false;
    if (!data) return;

    const append = page > 0;
    if (!append) renderHeaders(entity);
    renderTable(entity, data.items, append);
    state.totals[entity] = data.total;
    state.hasMore[entity] = (page + 1) * data.size < data.total;
    renderScrollStatus(entity);
}

function renderHeaders(entity) {
    const thead  = document.getElementById('thead-' + entity);
    const cols   = COLUMNS[entity];
    const active = state.sort[entity];
    const dir    = state.dir[entity];
    let html = '';
    html += '<th style="width:2rem"></th>';
    html += cols.map(col => {
        const info = col.anchor ? infoBtn(col.anchor, col.tip || '') : '';
        const clsAttr = col.cls ? ` class="${col.cls}"` : '';
        if (col.type === 'toggle') return `<th${clsAttr}>${esc(col.label)}${info}</th>`;
        const sortKey  = col.sortKey || col.key;
        if (col.type === 'action' && !col.sortKey) return `<th${clsAttr}>${esc(col.label)}${info}</th>`;
        const isActive = sortKey === active;
        const arrow    = isActive ? (dir === 'asc' ? ' ↑' : ' ↓') : '';
        const sortableCls = `sortable${isActive ? ' sort-active' : ''}${col.cls ? ' ' + col.cls : ''}`;
        return `<th class="${sortableCls}"
                    onclick="sortBy('${entity}', '${sortKey}')">${esc(col.label)}${arrow}${info}</th>`;
    }).join('');
    thead.innerHTML = html;
}

/** Header click: a new column sorts descending first (highest at the top); a second click reverses. */
function sortBy(entity, key) {
    if (state.sort[entity] === key) {
        state.dir[entity] = state.dir[entity] === 'asc' ? 'desc' : 'asc';
    } else {
        state.sort[entity] = key;
        state.dir[entity]  = 'desc';
    }
    const container = document.querySelector('#panel-' + entity + ' .table-scroll');
    if (container) container.scrollTop = 0;
    loadList(entity, 0);
}

function renderTable(entity, items, append) {
    const tbody = document.getElementById('tbody-' + entity);
    if (!append) tbody.innerHTML = '';
    const cols = COLUMNS[entity];

    if (entity === 'races') {
        if (append) state.raceItems = state.raceItems.concat(items);
        else state.raceItems = items;
    }
    if (entity in state.navItems) {
        if (append) state.navItems[entity] = state.navItems[entity].concat(items);
        else state.navItems[entity] = items;
    }

    const baseIdx = append ? tbody.children.length : 0;
    let selectionRestored = false;
    items.forEach((item, itemIdx) => {
        const globalIdx = baseIdx + itemIdx;
        const tr = document.createElement('tr');
        // A boat's former (or later) name, from a dated alias: its own row, which opens the
        // boat but is not selectable (it is not a separate record).
        if (item.aliasOf) {
            tr.classList.add('alias-row');
            tr.style.fontStyle = 'italic';
            tr.title = item.name + ' ' + renameWhen(item.aliasFrom, item.aliasUntil) + ', now ' + item.aliasOf;
            item = { ...item, name: item.name + ' \u2192 ' + item.aliasOf };
            // Opens and selects the boat it was renamed to, ready to edit
            tr.onclick = () => {
                if (entity in state.navIdx) state.navIdx[entity] = globalIdx;
                showBoat(item.id);
            };
            tr.appendChild(document.createElement('td'));
            appendRowCells(tr, cols, item);
            tbody.appendChild(tr);
            return;
        }
        if (item.excluded) {
            tr.classList.add('excluded');
            tr.title = item.exclusionReason
                ? 'Excluded: ' + item.exclusionReason
                : 'Excluded';
        }
        if (item.ignored)  tr.classList.add('ignored');
        if (state.selected[entity].has(item.id)) {
            tr.classList.add('selected');
            // A selection restored from a share link arrives as bare ids; pick up the row
            // data the action bar needs as the rows come in.
            if (!state.selectedData[entity].has(item.id)) {
                state.selectedData[entity].set(item.id, item);
                selectionRestored = true;
            }
        }
        tr.dataset.id = item.id;
        // A row click selects just this row and opens its detail; the first tick (nothing
        // else selected) does the same, while further ticks build a multi-row selection.
        const openRow = () => {
            if (entity === 'races') state.currentRaceIdx = globalIdx;
            if (entity in state.navIdx) state.navIdx[entity] = globalIdx;
            selectOnly(entity, item);
            loadDetail(entity, item.id, item);
        };
        const tdCb = document.createElement('td');
        tdCb.style.textAlign = 'center';
        const cb = document.createElement('input');
        cb.type = 'checkbox';
        cb.checked = state.selected[entity].has(item.id);
        cb.onclick = (e) => {
            e.stopPropagation();
            if (cb.checked && state.selected[entity].size === 0) openRow();
            else toggleSelect(entity, item, cb.checked);
        };
        tdCb.appendChild(cb);
        if (entity === 'clubs') {
            // Left-aligned so the tick boxes line up whether or not a ⚠ follows
            tdCb.style.textAlign = 'left';
            tdCb.style.whiteSpace = 'nowrap';
            if (item.currentFeed === false) tdCb.appendChild(noFeedAlert(item));
        }
        tr.appendChild(tdCb);
        tr.onclick = openRow;
        appendRowCells(tr, cols, item);
        tbody.appendChild(tr);
    });
    if (selectionRestored) updateMergeBar(entity);
}

/** Appends a list row's cells, one per column. */
function appendRowCells(tr, cols, item) {
    cols.forEach(col => {
        const td = document.createElement('td');
        if (col.cls) td.className = col.cls;
        if (col.type === 'action') {
            if (col.customCell) {
                col.customCell(td, item);
            } else {
                const text = col.render ? col.render(item) : col.label;
                const extraClass = col.btnClass ? col.btnClass(item) : '';
                const tooltip = col.title ? col.title(item) : null;
                if (text && col.action) {
                    const btn = document.createElement('button');
                    btn.className = 'link-btn' + (extraClass ? ' ' + extraClass : '');
                    btn.textContent = text;
                    if (tooltip) btn.title = tooltip;
                    else if (col.cls && text) btn.title = text; // Add title for truncated text cells
                    btn.onclick = (e) => {
                        e.stopPropagation();
                        col.action(item);
                    };
                    // col.designProfile(item) names a design whose profile shows on hover
                    const hoverDesignId = col.designProfile ? col.designProfile(item) : null;
                    if (hoverDesignId) attachDesignProfileHover(btn, hoverDesignId);
                    td.appendChild(btn);
                } else {
                    td.textContent = text || '';
                    if (tooltip) td.title = tooltip;
                    else if (col.cls && text) td.title = text; // Add title for truncated text cells
                    if (extraClass) td.className = ((td.className || '') + ' ' + extraClass).trim();
                }
            }
        } else {
            const v = col.key != null ? item[col.key] : item;
            const rawValue = v != null ? String(v) : '';
            td.innerHTML = col.render ? col.render(v) : esc(rawValue);
            // Add title attribute for cells that may be truncated (those with id-col or similar classes)
            if (col.cls && rawValue) {
                td.title = rawValue;
            }
        }
        tr.appendChild(td);
    });
}

/** "until 2021-08-14" / "from 2021-08-14" for a rename alias's dates. */
function renameWhen(from, until) {
    return [from ? 'from ' + from : '', until ? 'until ' + until : ''].filter(Boolean).join(' ');
}

function renderScrollStatus(entity) {
    const loaded = document.getElementById('tbody-' + entity).children.length;
    const total  = state.totals[entity];
    const html   = `<span>${loaded.toLocaleString()} of ${total.toLocaleString()}</span>`;
    const el = document.getElementById('scroll-status-' + entity);
    if (el) el.innerHTML = html;
}

function loadNextPage(entity) {
    if (!state.hasMore[entity] || state.loading[entity]) return;
    loadList(entity, state.pages[entity] + 1);
}

// Attach infinite-scroll listeners to all table-scroll containers, and restore any
// session-persisted chart preferences to their checkboxes.
document.addEventListener('DOMContentLoaded', () => {
    ['clubs', 'boats', 'designs', 'series', 'races'].forEach(entity => {
        const container = document.querySelector('#panel-' + entity + ' .table-scroll');
        if (!container) return;
        container.addEventListener('scroll', () => {
            if (container.scrollTop + container.clientHeight >= container.scrollHeight - 40) {
                loadNextPage(entity);
            }
        });
    });

    // Division-chart From-0 checkboxes (shared across races + series tabs).
    const xFrom = getDivChartXFromZero();
    const yFrom = getDivChartYFromZero();
    DIV_X_CHECKBOX_IDS.forEach(id => { const el = document.getElementById(id); if (el) el.checked = xFrom; });
    DIV_Y_CHECKBOX_IDS.forEach(id => { const el = document.getElementById(id); if (el) el.checked = yFrom; });
    const invert = getDivChartInvert();
    DIV_INVERT_CHECKBOX_IDS.forEach(id => { const el = document.getElementById(id); if (el) el.checked = invert; });

    // Race-division-chart toggles.
    const elapsedCb = document.getElementById('race-show-elapsed');
    const errCb = document.getElementById('race-show-error-bars');
    const trendCb = document.getElementById('race-show-trend');
    if (elapsedCb) elapsedCb.checked = showRaceElapsed;
    if (errCb) errCb.checked = showRaceErrorBars;
    if (trendCb) trendCb.checked = showRaceTrendLine;

    // Series-chart linear-trend + elapsed toggles.
    const seriesTrendCb = document.getElementById('series-show-trend');
    if (seriesTrendCb) seriesTrendCb.checked = showSeriesTrend;
    const seriesElapsedCb = document.getElementById('series-show-elapsed');
    if (seriesElapsedCb) seriesElapsedCb.checked = showSeriesElapsed;

    // Show-legend toggle (shared across race + series charts).
    ['race-show-legend', 'series-show-legend'].forEach(id => {
        const el = document.getElementById(id);
        if (el) el.checked = showLegend;
    });
});

async function loadDetail(entity, id, item, {scroll = true} = {}) {
    state.openDetail = {entity, id};   // for share links
    if (entity === 'series') {
        loadSeriesChart(id);
        const jd = document.getElementById('json-raw-series');
        if (jd) jd.innerHTML = renderRawJson(item);
        return;
    }

    const data = await fetchJson('/api/' + entity + '/' + encodeURIComponent(id));
    if (!data) return;

    const panel = document.getElementById('detail-' + entity);

    if (entity === 'races') {
        setupRaceDivisionChart(id, data);
    }

    if (entity === 'clubs' && panel) {
        panel.innerHTML = renderClubDetail(data);
    }

    if (entity === 'designs') {
        const dpDiv = document.getElementById('dp-detail-designs');
        if (dpDiv) {
            const dp = await fetchJson('/api/designs/' + encodeURIComponent(id) + '/profile');
            dpDiv.innerHTML = renderDesignProfile(dp);
            if (dp && dp.profile)
                setTimeout(() => renderProfileChart(dp.profile, 'dp-profile-chart', DP_SPOKES), 0);
        }
    }

    if (entity === 'boats') {
        document.getElementById('ref-factors-boats').innerHTML = '';
        const pfDiv = document.getElementById('pf-detail-boats');
        pfDiv.innerHTML = '<em>Loading…</em>';
        const pfData = await fetchJson('/api/boats/' + encodeURIComponent(id) + '/pf');
        pfDiv.innerHTML = pfData ? renderBoatPf(pfData) : '<em>No PF data available</em>';
        const boatDpDiv = document.getElementById('pf-design-profile');
        if (boatDpDiv && data.designId) {
            const dp = await fetchJson('/api/designs/' + encodeURIComponent(data.designId) + '/profile');
            boatDpDiv.innerHTML = renderDesignProfile(dp, 'pf-dp-chart');
            if (dp && dp.profile)
                setTimeout(() => renderProfileChart(dp.profile, 'pf-dp-chart', DP_SPOKES), 0);
        }

        const aliasDiv = document.getElementById('aliases-boats');
        const identities = await fetchJson('/api/boats/' + encodeURIComponent(id) + '/identities');
        aliasDiv.innerHTML = renderBoatIdentities(identities);

        // Store loaded boat data for possible reuse (edit flow is selection-driven now)
        state.lastDetailBoat = data;
    }
    if (entity in state.navIdx) updateEntityNav(entity, id);

    const jd = document.getElementById('json-raw-' + entity);
    if (jd) jd.innerHTML = renderRawJson(data);

    if (panel) panel.classList.add('visible');
    if (scroll) {
        if (entity === 'races') {
            document.getElementById('division-section-races').scrollIntoView({behavior: 'smooth', block: 'start'});
        } else if (entity in state.navIdx) {
            // Prev / Next at the top of the page, with the detail below
            const nav = document.getElementById('nav-' + entity);
            if (nav) window.scrollTo(0, nav.getBoundingClientRect().top + window.scrollY);
        } else if (panel) {
            panel.scrollIntoView({behavior: 'smooth', block: 'start'});
        }
    }
}

/**
 * The clubs page detail: short name linked to the club's web site (its id is the domain),
 * full name, state, email as mailto links, and the result URLs its races are imported from.
 */
function renderClubDetail(club) {
    const attr = s => esc(s).replace(/"/g, '&quot;');
    // Only http(s) links: the URLs come from clubs.yaml, which edit requests feed into
    const link = (url, text) => /^https?:\/\//i.test(url)
        ? `<a href="${attr(url)}" target="_blank" rel="noopener">${esc(text || url)}</a>`
        : esc(text || url);
    const site = 'https://' + club.id;
    const emails = (club.email || '').split(/[,;\s]+/).filter(Boolean)
        .map(e => `<a href="mailto:${attr(e)}">${esc(e)}</a>`).join(', ');

    const feeds = [];
    for (const g of club.topyachtGroups || []) {
        if (!g.urls || g.urls.length === 0) continue;
        feeds.push(`<li>TopYacht — ${esc(g.name || g.prefix || 'event')}<ul>`
            + g.urls.map(u => `<li>${link(u)}</li>`).join('') + '</ul></li>');
    }
    // SailSys: link the public results pages on app.sailsys.com.au rather than the API. A series
    // page needs the SailSys club id, taken from the club's SailSys club entry; without one the
    // series falls back to its API URL.
    const sailsysClubId = (club.sailsysEvents || []).map(e => e.clubId).find(id => id != null);
    for (const e of club.sailsysEvents || []) {
        if (!e.url) continue;
        const what = e.clubId != null ? 'club ' + e.clubId + ' (current series)' : 'series ' + e.seriesId;
        const web = e.clubId != null ? `https://app.sailsys.com.au/club/${e.clubId}/profile`
            : sailsysClubId != null ? `https://app.sailsys.com.au/club/${sailsysClubId}/results/series/${e.seriesId}/races`
            : e.url;
        feeds.push(`<li>SailSys — ${esc(e.name || what)}<ul><li>${link(web)}</li></ul></li>`);
    }

    return `<h3>${link(site, club.shortName || club.id)}${club.longName ? ' — ' + esc(club.longName) : ''}</h3>
        <dl>
            <dt>Web site</dt><dd>${link(site, club.id)}</dd>
            <dt>Full name</dt><dd>${esc(club.longName) || '—'}</dd>
            <dt>State</dt><dd>${esc(club.state) || '—'}</dd>
            <dt>Email</dt><dd>${emails || '—'}</dd>
            <dt>Results feeds</dt><dd>${feeds.length
                ? '<ul class="club-feeds">' + feeds.join('') + '</ul>'
                : 'None configured: data is historic only.'}</dd>
        </dl>`;
}

/**
 * The boat's identities (the names it raced under), oldest first, with when each raced, its
 * clubs and its aliases; a single identity with no aliases shows nothing.
 */
function renderBoatIdentities(identities) {
    if (!Array.isArray(identities) || identities.length === 0) return '';
    const hasAliases = identities.some(i => i.aliases && i.aliases.length > 0);
    if (identities.length === 1 && !hasAliases) return '';
    const rows = identities.map(i => {
        const when = identityWhen(i);
        const aliases = (i.aliases || []).map(aliasText).join(', ');
        return `<tr${i.current ? ' style="font-weight:bold;"' : ''}><td>${esc(i.sailNumber || '')}</td><td>${esc(i.name || '')}</td>
            <td>${when}</td><td>${i.races || 0}</td><td>${esc((i.clubIds || []).join(', '))}</td><td>${aliases}</td></tr>`;
    }).join('');
    return renderNameHistory(identities) + `<strong>Identities</strong>
      <table style="width:auto;margin-top:0.4rem;">
        <thead><tr><th>Sail #</th><th>Name</th><th>Raced</th><th>Races</th><th>Clubs</th><th>Aliases</th></tr></thead>
        <tbody>${rows}</tbody>
      </table>`;
}

/** An alias as text: "sail name", or just the sail number or the name. */
function aliasText(a) {
    return esc([a.sailNumber, a.name].filter(Boolean).join(' '));
}

/** When an identity was used: its from/until dates, else its first and last race. */
function identityWhen(i) {
    const from = i.from || i.firstRace;
    const until = i.until || i.lastRace;
    if (!from && !until) return '<span style="color:#999">no races</span>';
    return esc((from || '…') + ' to ' + (until || '…'));
}

/**
 * The names a boat has raced under, in order: e.g. "About Time, then Sail Exchange, then
 * Kanreki". Empty if it has one identity.
 */
function renderNameHistory(identities) {
    if (identities.length < 2) return '';
    const parts = identities.map(i => i.current ? `<strong>${esc(i.name)}</strong>` : esc(i.name));
    return `<div style="margin-bottom:0.5rem;">Name history: ${parts.join(', then ')}</div>`;
}

function renderBoatPf(data) {
    const boatHeading = `<div id="pf-boat-heading" style="font-size:1.05rem;font-weight:bold;margin-bottom:0.4rem;">${data.boatName ? esc(data.boatName) : ''}</div>`;

    function row(label, pf, rf) {
        if (!pf && !rf) return `<tr><td>${label}</td><td colspan="7" style="color:#999">—</td></tr>`;
        const rfVal    = rf  ? rf.value.toFixed(4)   : '—';
        const rfWt     = rf  ? rf.weight.toFixed(3)  : '—';
        const rfGen    = rf  && rf.generation != null ? rf.generation : '—';
        const pfVal   = pf ? pf.value.toFixed(4)  : '—';
        const pfWt    = pf ? pf.weight.toFixed(3) : '—';
        const delta    = pf && pf.referenceDelta != null
            ? (pf.referenceDelta >= 0 ? '+' : '') + pf.referenceDelta.toFixed(4) : '—';
        const races    = pf ? pf.raceCount : '—';
        return `<tr>
          <td>${label}</td>
          <td>${rfVal}</td>
          <td>${rfWt}</td>
          <td>${rfGen}</td>
          <td>${pfVal}</td>
          <td>${pfWt}</td>
          <td>${delta}</td>
          <td>${races}</td>
        </tr>`;
    }

    let html = boatHeading + `<strong>Performance factors (${data.currentYear})</strong>
      <table style="width:auto;margin-top:0.4rem;">
        <thead><tr>
          <th>Variant${infoBtn('col-pf-variant','Spin, Non-Spin, or Two-Handed handicap variant.')}</th>
          <th>RF${infoBtn('col-pf-rf','Reference Factor — IRC-equivalent handicap derived from certificates. Comparable to IRC ratings (TCC) of {targetYearPhrase}.')}</th>
          <th>RF Wt${infoBtn('col-ref-weight','RF confidence weight: 1.0 = direct certificate, lower = inferred or multi-hop conversion.')}</th>
          <th>Gen${infoBtn('col-rf-gen','RF generation — the pipeline step that assigned this factor. Lower = earlier/more-direct; higher = later propagation or cross-variant fill.')}</th>
          <th>PF${infoBtn('col-pf-value','Performance Factor — back-calculated handicap averaged across this boat\'s race history. Comparable to IRC ratings (TCC) of {targetYearPhrase}.')}</th>
          <th>PF Wt${infoBtn('col-pf-weight','PF confidence weight — proportional to number of informative races.')}</th>
          <th>Delta${infoBtn('col-pf-delta','PF minus RF. Near zero = race history is consistent with the certificate.')}</th>
          <th>Races${infoBtn('col-pf-races','Number of races contributing to this PF estimate.')}</th>
        </tr></thead>
        <tbody>
          ${row('Spin',       data.spin,      data.rfSpin)}
          ${row('Non-spin',   data.nonSpin,   data.rfNonSpin)}
          ${row('Two-handed', data.twoHanded, data.rfTwoHanded)}
        </tbody>
      </table>`;

    if (data.profile) {
        const score = data.profile.overallScore != null ? data.profile.overallScore.toFixed(3) : '—';
        html += `<div style="display:inline-block;vertical-align:top;text-align:left;margin-right:1.5rem;">`;
        html += `<div style="margin-top:0.75rem;font-weight:bold;font-size:0.9rem;">${data.boatName ? esc(data.boatName) + ' — ' : ''}Performance Profile ${infoBtn('chart-profile', 'Radar chart: six fleet-relative percentile scores based on the last 24 months. Frequency: how often the boat races. Diversity: distinct opponents raced. Consistency: how tight the residuals are. NonChaotic: whether the boat\'s errors come in orderly races, where the rest of the fleet finished close to its handicaps (its own), or in disorderly races (excusable), regardless of how big they are. Stability: flatness of trend (level=best, declining=worst). Results: average finishing place on PF-corrected time in its divisions (independent of how often it races).')}</div>`;
        html += `  <div id="pf-profile-chart"></div>`;
        html += `  <div style="text-align:center;font-size:0.85rem;color:#555;margin-top:0.1rem;">PP: ${score}</div>`;
        html += `</div>`;
        // The boat's design profile and links, filled in by loadDetail
        html += `<div id="pf-design-profile" style="display:inline-block;vertical-align:top;text-align:left;"></div>`;
        html += renderLinks(data.links);
        setTimeout(() => renderProfileChart(data.profile, 'pf-profile-chart', PP_SPOKES), 0);
    }

    else
        html += `<div id="pf-design-profile"></div>` + renderLinks(data.links);

    const certs = data.certificates || [];
    const hasHistory = (data.pfHistory && data.pfHistory.length > 0) || certs.some(c => c.irc);
    const hasResiduals = data.residuals && data.residuals.length > 0;
    if (hasHistory || hasResiduals) {
        // One period selector for both charts, which share their horizontal axis
        const sel = window._residualMonths != null ? window._residualMonths : 0;
        html += `<div style="margin-top:0.75rem;"><label style="font-size:0.85rem;font-weight:normal;">Show: <select id="residual-months" onchange="window._residualMonths=parseInt(this.value,10)||0; renderBoatCharts()">
            <option value="0"${sel === 0 ? ' selected' : ''}>All time</option>
            <option value="6"${sel === 6 ? ' selected' : ''}>Last 6 months</option>
            <option value="12"${sel === 12 ? ' selected' : ''}>Last 12 months</option>
            <option value="18"${sel === 18 ? ' selected' : ''}>Last 18 months</option>
            <option value="24"${sel === 24 ? ' selected' : ''}>Last 24 months</option>
            <option value="60"${sel === 60 ? ' selected' : ''}>Last 60 months</option>
        </select></label></div>`;
    }

    if (hasHistory) {
        html += `<div style="margin-top:0.75rem;font-weight:bold;font-size:0.9rem;">PF history ${infoBtn('chart-pf-history','This boat\'s PF as it stood on 1 July of each past season: the same analysis rerun on only the races and certificates known by then. The last point is the current PF. A flat line means the boat has performed consistently; a step shows a change (crew, sails, modifications). Larger, darker markers carry more weight. Unjoined markers are the boat\'s certificates as the IRC TCC of their own year and variant (ORC and AMS converted through the conversion graph), plotted at 1 July of the certificate year: square IRC, triangle ORC, cross AMS.')}</div>`;
        html += '<div id="pf-history-chart"></div>';
    }

    if (hasResiduals) {
        html += `<div style="margin-top:0.75rem;font-weight:bold;font-size:0.9rem;">Per-race residuals ${infoBtn('chart-residuals','Scatter plot of back-calculated factor per race over time. Each point is one race division; colour intensity reflects the entry weight used in the PF optimiser. Points close to zero indicate the boat raced close to its PF.')}</div>`;
        html += '<div id="pf-residual-chart"></div>';
    }

    if (certs.length > 0)
        html += renderCertificateHistory(certs, (data.identities || []).length > 1);

    if (hasHistory || hasResiduals) {
        setTimeout(() => {
            window._lastBoatPf = data;
            window._lastResiduals = data.residuals || [];
            window._lastResidualIdentities = data.identities;
            renderBoatCharts();
        }, 0);
    }
    return html;
}

/**
 * Rename markers for a boat chart dated on x: a vertical line where the boat started racing
 * under each later identity (its from date, else its first race), the former name to its left
 * and the new name to its right. Splits before {@code fromDate} (a chart's cutoff) are left out.
 */
function renameSplits(identities, fromDate) {
    const ids = identities || [];
    const list = [];
    for (let k = 1; k < ids.length; k++) {
        const at = ids[k].from || ids[k].firstRace;
        if (at && (!fromDate || at >= fromDate)) list.push({ x: at, before: ids[k - 1].name, after: ids[k].name });
    }
    const label = (x, text, left) => ({ xref: 'x', yref: 'paper', x, y: 1, yanchor: 'bottom',
        xanchor: left ? 'right' : 'left', xshift: left ? -3 : 3,
        showarrow: false, font: { size: 10, color: '#555' }, text: esc(text) });
    return {
        shapes: list.map(sp => ({ type: 'line', xref: 'x', yref: 'paper', x0: sp.x, x1: sp.x,
            y0: 0, y1: 1, line: { color: '#888', width: 1, dash: 'dot' } })),
        annotations: list.flatMap(sp => [label(sp.x, sp.before, true), label(sp.x, sp.after, false)])
    };
}

/** The start date of the period selected for the boat charts, or null for all time. */
function boatChartCutoff() {
    const months = window._residualMonths || 0;
    if (months <= 0) return null;
    const cutoff = new Date();
    cutoff.setMonth(cutoff.getMonth() - months);
    return cutoff.toISOString().slice(0, 10);
}

/** Where a certificate is plotted: 1 July of its year. */
function certDate(c) {
    return c.year + '-07-01';
}

/**
 * The x range shared by the PF history and residual charts, so they line up vertically:
 * from the selected cutoff (else the earliest point of either chart) to today, padded a month.
 */
function boatChartRange(data, cutoff) {
    const today = new Date().toISOString().slice(0, 10);
    const dates = [today];
    (data.residuals || []).forEach(r => r.date && dates.push(r.date));
    (data.pfHistory || []).forEach(h => h.cutoff && dates.push(h.cutoff));
    (data.certificates || []).filter(c => c.irc).forEach(c => dates.push(certDate(c)));
    const shown = cutoff ? dates.filter(d => d >= cutoff) : dates;
    const pad = (d, months) => {
        const x = new Date(d + 'T00:00:00Z');
        x.setUTCMonth(x.getUTCMonth() + months);
        return x.toISOString().slice(0, 10);
    };
    const start = cutoff || shown.reduce((a, b) => a < b ? a : b);
    return [pad(start, -1), pad(today, 1)];
}

/** Layout shared by the boat charts: x range, margins and legend, so their plot areas match. */
function boatChartLayout(range) {
    return {
        xaxis: { range: range, type: 'date' },
        margin: { t: 40, b: 50, l: 60, r: 20 },
        legend: { orientation: 'h', x: 0, xanchor: 'left', y: -0.15, yanchor: 'top' },
        showlegend: true
    };
}

/** Draws the PF history and residual charts of the last loaded boat, over the same period. */
function renderBoatCharts() {
    const data = window._lastBoatPf;
    if (!data) return;
    const cutoff = boatChartCutoff();
    const range = boatChartRange(data, cutoff);
    renderPfHistoryChart(data, range, cutoff);
    renderResidualChart(window._lastResiduals || [], range, cutoff);
}

/** The variant of a certificate, as a PF history key. */
function certVariant(c) {
    return c.twoHanded ? 'twoHanded' : c.nonSpinnaker ? 'nonSpin' : 'spin';
}

/** A boat's certificates, newest first, each with its IRC equivalent for its year and variant. */
function renderCertificateHistory(certs, showName) {
    const variantName = { spin: 'Spin', nonSpin: 'Non-spin', twoHanded: 'Two-handed' };
    const rows = certs.map(c => {
        const flags = [c.club ? 'club' : null, c.windwardLeeward ? 'WL' : null].filter(f => f).join(', ');
        const irc = c.irc ? c.irc.value.toFixed(4) : '—';
        const wt = c.irc ? c.irc.weight.toFixed(3) : '—';
        return `<tr>
          <td>${c.year}</td>
          <td>${esc(c.system)}</td>
          <td>${variantName[certVariant(c)]}</td>
          <td>${esc(flags)}</td>
          <td>${c.value.toFixed(4)}</td>
          <td>${irc}</td>
          <td>${wt}</td>
          <td>${esc(c.certificateNumber || '')}</td>
          <td>${esc(c.expiryDate || '')}</td>
          ${showName ? `<td>${esc(c.name || '')}${c.sailNumber ? ' (' + esc(c.sailNumber) + ')' : ''}</td>` : ''}
        </tr>`;
    }).join('');
    return `<div style="margin-top:0.75rem;font-weight:bold;font-size:0.9rem;">Certificates ${infoBtn('cert-history','Every certificate held for this boat, newest first. IRC equiv is the certificate as the IRC TCC of its own year and variant: an IRC certificate as is, ORC and AMS converted through the conversion graph. Wt is the confidence of that conversion. Only certificates of the last 5 years count toward the RF.')}</div>
      <table style="width:auto;margin-top:0.4rem;">
        <thead><tr>
          <th>Year</th><th>System</th><th>Variant</th><th>Flags</th><th>Value</th><th>IRC equiv</th><th>Wt</th><th>Number</th><th>Expires</th>${showName ? '<th>Name</th>' : ''}
        </tr></thead>
        <tbody>${rows}</tbody>
      </table>`;
}

// A boat's PF at each season's 1 July cutoff (data.pfHistory), with the current PF as the
// last point, one line per variant it has raced; and its certificates as IRC equivalents.
function renderPfHistoryChart(data, range, cutoff) {
    const container = document.getElementById('pf-history-chart');
    if (!container || typeof Plotly === 'undefined') return;
    const today = new Date().toISOString().slice(0, 10);
    const variants = [
        ['spin', 'Spin', 'rgba(0,100,255,1)'],
        ['nonSpin', 'Non-spin', 'rgba(255,75,0,1)'],
        ['twoHanded', 'Two-handed', 'rgba(0,150,80,1)']
    ];
    const traces = [];
    for (const [key, name, color] of variants) {
        let pts = (data.pfHistory || []).filter(h => h.pf && h.pf[key])
            .map(h => ({ date: h.cutoff, value: h.pf[key].value, weight: h.pf[key].weight, races: h.pf[key].races, current: false }));
        if (pts.length === 0) continue;
        const cur = data[key];
        if (cur && cur.value != null && cur.raceCount > 0)
            pts.push({ date: today, value: cur.value, weight: cur.weight, races: cur.raceCount, current: true });
        if (cutoff) pts = pts.filter(p => p.date >= cutoff);
        if (pts.length === 0) continue;
        traces.push({
            x: pts.map(p => p.date),
            y: pts.map(p => p.value),
            mode: 'lines+markers',
            type: 'scatter',
            name: name,
            line: { color: color, width: 1.5 },
            marker: {
                color: pts.map(p => color.replace(/[\d.]+\)$/, Math.max(0.35, Math.min(1, p.weight)).toFixed(2) + ')')),
                size: pts.map(p => 6 + 6 * Math.min(Math.max(p.weight, 0), 1)),
                symbol: pts.map(p => p.current ? 'diamond' : 'circle')
            },
            text: pts.map(p => `${name} ${p.current ? '(current)' : 'at ' + p.date}<br>PF ${p.value.toFixed(4)}  wt ${p.weight.toFixed(3)}<br>${p.races} races`),
            hoverinfo: 'text'
        });
    }
    // Certificates as IRC equivalents: one trace per system, coloured by variant
    const variantColor = Object.fromEntries(variants.map(([key, , color]) => [key, color]));
    const variantName = Object.fromEntries(variants.map(([key, name]) => [key, name]));
    const symbols = { IRC: 'square', ORC: 'triangle-up', AMS: 'x' };
    for (const system of ['IRC', 'ORC', 'AMS']) {
        const certs = (data.certificates || []).filter(c => c.system === system && c.irc
            && (!cutoff || certDate(c) >= cutoff));
        if (certs.length === 0) continue;
        traces.push({
            x: certs.map(certDate),
            y: certs.map(c => c.irc.value),
            mode: 'markers',
            type: 'scatter',
            name: system + ' certificates',
            marker: {
                color: certs.map(c => variantColor[certVariant(c)].replace(/[\d.]+\)$/,
                    Math.max(0.35, Math.min(1, c.irc.weight)).toFixed(2) + ')')),
                size: 9,
                symbol: symbols[system] || 'circle',
                line: { width: 1, color: '#333' }
            },
            text: certs.map(c => `${system} ${c.year} ${variantName[certVariant(c)]}`
                + `${c.club ? ' club' : ''}${c.windwardLeeward ? ' WL' : ''}`
                + `<br>value ${c.value.toFixed(4)}`
                + (system === 'IRC' ? '' : `<br>IRC equiv ${c.irc.value.toFixed(4)}  wt ${c.irc.weight.toFixed(3)}`)
                + (c.name ? `<br>${esc(c.name)}` : '')),
            hoverinfo: 'text'
        });
    }
    const splits = renameSplits(data.identities, cutoff);
    const layout = {
        ...boatChartLayout(range),
        yaxis: { title: 'PF / IRC equiv', tickformat: '.3f' },
        height: 340,
        shapes: splits.shapes,
        annotations: splits.annotations
    };
    Plotly.newPlot(container, traces, layout, { responsive: true })
        .then(() => Plotly.Plots.resize(container));
}

function renderResidualChart(residuals, range, cutoffStr) {
    const container = document.getElementById('pf-residual-chart');
    if (!container || typeof Plotly === 'undefined') return;

    if (cutoffStr)
        residuals = residuals.filter(r => r.date >= cutoffStr);
    const splits = renameSplits(window._lastResidualIdentities, cutoffStr);

    const spin = residuals.filter(r => !r.nonSpinnaker);
    const nonSpin = residuals.filter(r => r.nonSpinnaker);

    // Negate residuals so faster/better results plot above the zero line.
    // Raw residual = log(elapsed) + log(PF) - log(T_div); positive means slower than reference.
    function makeTrace(entries, name, baseColor) {
        return {
            x: entries.map(e => e.date),
            y: entries.map(e => -e.residual),
            mode: 'markers',
            type: 'scatter',
            name: name,
            marker: {
                color: entries.map(e => {
                    const a = (Math.max(0.45, Math.min(1.0, e.weight))).toFixed(2);
                    return baseColor.replace(/[\d.]+\)$/, a + ')');
                }),
                size: entries.map(e => 5 + 4 * Math.min(Math.max(e.weight, 0), 1)),
                symbol: entries.map(e => e.weight < 0.01 ? 'x' : 'circle')
            },
            text: entries.map(e => {
                const parts = [];
                if (e.seriesName) parts.push(esc(e.seriesName));
                if (e.raceName)   parts.push(esc(e.raceName));
                parts.push(e.division || '—');
                parts.push(`w=${e.weight.toFixed(2)}  r=${(-e.residual).toFixed(4)}`);
                return parts.join('<br>');
            }),
            customdata: entries.map(e => ({ raceId: e.raceId, seriesId: e.seriesId })),
            hoverinfo: 'text+x'
        };
    }

    const traces = [];
    if (spin.length > 0) traces.push(makeTrace(spin, 'Spin', 'rgba(0,100,255,1)'));
    if (nonSpin.length > 0) traces.push(makeTrace(nonSpin, 'Non-spin', 'rgba(255,75,0,1)'));

    // Use a fixed ±0.2 axis so graphs are comparable across boats.
    // If any value falls outside that range, double the height and let Plotly auto-scale.
    const allY = residuals.map(e => -e.residual);
    const maxAbs = allY.length > 0 ? Math.max(...allY.map(v => Math.abs(v))) : 0;
    const overflow = maxAbs > 0.2;

    const layout = {
        ...boatChartLayout(range),
        title: 'Per-race residuals — faster above zero',
        yaxis: {
            title: 'Performance (+ = faster)',
            zeroline: true,
            ...(overflow ? {} : { range: [-0.2, 0.2] })
        },
        shapes: [{ type: 'line', x0: 0, x1: 1, xref: 'paper', y0: 0, y1: 0, line: { color: '#888', width: 1, dash: 'dash' } },
            ...splits.shapes],
        annotations: splits.annotations,
        height: overflow ? 600 : 340
    };

    Plotly.newPlot(container, traces, layout, { responsive: true })
        .then(() => Plotly.Plots.resize(container));

    container.removeAllListeners && container.removeAllListeners('plotly_click');
    container.on('plotly_click', (eventData) => {
        if (!eventData.points || !eventData.points.length) return;
        const pt = eventData.points[0];
        if (!pt.customdata || !pt.customdata.raceId) return;
        gotoEntity('races', {id: pt.customdata.raceId});
    });
}

/** Display names of well-known sites, by host suffix; other links show their host. */
const LINK_SITES = [
    ['sailboatdata.com', 'SailboatData'],
    ['boat-specs.com', 'Boat-Specs'],
    ['wikipedia.org', 'Wikipedia'],
    ['orc.org', 'ORC'],
];

/** The text shown for a link: its label, else the site name, else the host. */
function linkText(link) {
    if (link.label) return link.label;
    let host;
    try { host = new URL(link.url).hostname.replace(/^www\./, ''); } catch (e) { return link.url; }
    const site = LINK_SITES.find(([suffix]) => host === suffix || host.endsWith('.' + suffix));
    return site ? site[1] : host;
}

/** A "Links:" line for a boat or design detail, or '' when there are none. */
function renderLinks(links) {
    if (!links || links.length === 0) return '';
    const attr = v => esc(v).replace(/"/g, '&quot;');
    const items = links.map(l => `<a href="${attr(l.url)}" target="_blank" rel="noopener noreferrer"`
        + ` title="${attr(l.url)}">${esc(linkText(l))}</a>`);
    return `<div class="detail-links" style="margin-top:0.4rem;font-size:0.9rem;">Links: ${items.join(' · ')}</div>`;
}

/** Links as edit-form text: one per line, the URL then the label if any. */
function linksToText(links) {
    return (links || []).map(l => l.label ? l.url + ' ' + l.label : l.url).join('\n');
}

/** Parses edit-form text (see {@link linksToText}) back into [{url, label}]. */
function textToLinks(text) {
    return (text || '').split('\n')
        .map(line => line.trim())
        .filter(line => line)
        .map(line => {
            const m = line.match(/^(\S+)\s*(.*)$/);
            return m[2] ? {url: m[1], label: m[2]} : {url: m[1]};
        });
}

/**
 * A design profile section: heading, design year, radar chart (in the element with id
 * chartId, for the caller to draw), DP score and the design's links. Shown on the designs
 * page detail and, for its design, on a boat's detail.
 */
function renderDesignProfile(dp, chartId = 'dp-profile-chart') {
    if (!dp) return '';
    const name = esc((dp.designName || dp.designId) + (dp.flags || ''));
    const heading = `<div style="margin-top:0.75rem;font-weight:bold;font-size:0.9rem;">${name} — Design Profile ${infoBtn('chart-design-profile', DESIGN_PROFILE_TIP)}</div>`;
    const y = dp.designYear;
    const yearLine = '<div style="color:#555;font-size:0.85rem;">Design year: ' + (y
        ? y.year + (y.source === 'manual' ? ' (set manually)' : ` (earliest ORC age date of ${y.boats} boat${y.boats !== 1 ? 's' : ''})`)
        : 'unknown — set it on the edit form') + '</div>';
    if (!dp.profile)
        return heading + yearLine + '<div style="color:#777;font-size:0.9rem;">No design profile: fewer than 3 boats of this design raced 3 or more times in the last 24 months.</div>'
            + renderLinks(dp.links);
    const p = dp.profile;
    return heading + yearLine
        + `<div style="display:inline-block;vertical-align:top;text-align:left;">`
        + `  <div id="${chartId}"></div>`
        + `  <div style="text-align:center;font-size:0.85rem;color:#555;margin-top:0.1rem;">DP: ${p.overallScore.toFixed(3)} — ${p.activeBoats} active boats</div>`
        + `</div>`
        + renderLinks(dp.links);
}

const DESIGN_PROFILE_TIP = 'Radar chart: six percentile scores among designs with at least 3 active boats (3+ races in the last 24 months, modified boats included). '
    + 'Quantity: active boats. Ubiquity: effective number of clubs (10 boats at one club = 1, evenly over five clubs = 5). '
    + 'Frequency: races per active boat. Results: the boats\' average finishing place on PF-corrected time. '
    + 'Consistency: how little the boats\' PFs differ from the design RF (the boats sail to the class rating). Modern: the design year — newer scores higher; a design with no year scores 0.5. The year is set on the design edit form, or else is the earliest ORC certificate age date of its boats.';

/** Radar chart of a boat (PP_SPOKES) or design (DP_SPOKES) profile, in the spokes' area order. */
function renderProfileChart(profile, containerId, spokes) {
    const container = document.getElementById(containerId);
    if (!container || typeof Plotly === 'undefined') return;

    const labels = spokes.map(s => s.label);
    const values = spokes.map(s => profile[s.key] ?? 0);

    // Close the polygon
    const theta = [...labels, labels[0]];
    const r     = [...values, values[0]];

    const trace = {
        type: 'scatterpolar',
        r,
        theta,
        fill: 'toself',
        fillcolor: 'rgba(31,119,180,0.15)',
        line: { color: 'rgba(31,119,180,0.8)', width: 2 },
        hovertemplate: '%{theta}: %{r:.2f}<extra></extra>'
    };

    const layout = {
        polar: {
            radialaxis: { visible: true, range: [0, 1], tickvals: [0.25, 0.5, 0.75, 1.0] },
            angularaxis: { direction: 'clockwise' }
        },
        showlegend: false,
        width: 360,
        height: 320,
        margin: { t: 30, b: 30, l: 70, r: 70 }
    };

    Plotly.newPlot(container, [trace], layout, { responsive: false });
}

// ---- Selection and merge (boats and designs) ----

function toggleSelect(entity, item, checked) {
    if (checked) {
        state.selected[entity].add(item.id);
        state.selectedData[entity].set(item.id, item);
    } else {
        state.selected[entity].delete(item.id);
        state.selectedData[entity].delete(item.id);
    }
    rowOf(entity, item.id)?.classList.toggle('selected', checked);
    // Any change to the selection closes the previously-opened detail panel; the
    // action bar is the new focus for the user until they click another row.
    const panel = document.getElementById('detail-' + entity);
    if (panel) panel.classList.remove('visible');
    // The club edit form is for one club: any other selection cancels it
    if (entity === 'clubs' && editingClubId != null
        && !(state.selected.clubs.size === 1 && state.selected.clubs.has(editingClubId)))
        hideEditClubPanel();
    updateMergeBar(entity);
}

/** The table row of the given item, if it is loaded. */
function rowOf(entity, id) {
    return document.querySelector('#tbody-' + entity + ' tr[data-id="' + CSS.escape(id) + '"]');
}

/**
 * Selects just this item, as a click on its row does: clears the rest of the selection (and
 * the panels acting on it), then ticks the item. An open detail panel stays open for the
 * caller to refill.
 */
function selectOnly(entity, item) {
    if (state.selected[entity].size === 1 && state.selected[entity].has(item.id)) return;
    const panel = document.getElementById('detail-' + entity);
    const detailOpen = panel?.classList.contains('visible');
    clearSelection(entity);
    const cb = rowOf(entity, item.id)?.querySelector('td:first-child input[type=checkbox]');
    if (cb) cb.checked = true;
    toggleSelect(entity, item, true);
    if (detailOpen) panel.classList.add('visible');
}

const ENTITY_NOUNS = {
    boats: 'boat', designs: 'design', clubs: 'club', series: 'series', races: 'race'
};

function updateMergeBar(entity) {
    const n   = state.selected[entity].size;
    const bar = document.getElementById('merge-bar-' + entity);
    if (!bar) return;
    bar.style.display = n >= 1 ? '' : 'none';
    const noun = ENTITY_NOUNS[entity] || entity;
    const label = (entity === 'series') ? (n + ' series selected')
                : (n + ' ' + noun + (n !== 1 ? 's' : '') + ' selected');
    document.getElementById('merge-bar-count-' + entity).textContent = label;

    const items = Array.from(state.selectedData[entity].values());

    const mergeable = (entity === 'boats' || entity === 'designs');
    const w = isWriteAllowed();
    const mergeBtn = document.getElementById('merge-btn-' + entity);
    const reqBtn   = document.getElementById('merge-request-btn-' + entity);
    if (mergeBtn) mergeBtn.style.display = (mergeable && n >= 2 && w)  ? '' : 'none';
    if (reqBtn)   reqBtn.style.display   = (mergeable && n >= 2 && !w) ? '' : 'none';

    // Edit (boats only) — single selection for full edit; 2+ for club-only bulk edit.
    if (entity === 'boats')
    {
        const editBtn = document.getElementById('edit-btn-boats');
        const editReq = document.getElementById('edit-request-btn-boats');
        const editClubBtn = document.getElementById('edit-club-btn-boats');
        const editClubReq = document.getElementById('edit-club-request-btn-boats');
        if (editBtn) editBtn.style.display = (n === 1 && w) ? '' : 'none';
        if (editReq) editReq.style.display = (n === 1 && !w) ? '' : 'none';
        if (editClubBtn) editClubBtn.style.display = (n >= 2 && w) ? '' : 'none';
        if (editClubReq) editClubReq.style.display = (n >= 2 && !w) ? '' : 'none';
    }

    // Edit club (single selection)
    if (entity === 'clubs') {
        const editBtn = document.getElementById('edit-btn-clubs');
        const editReq = document.getElementById('edit-request-btn-clubs');
        if (editBtn) editBtn.style.display = (n === 1 && w) ? '' : 'none';
        if (editReq) editReq.style.display = (n === 1 && !w) ? '' : 'none';
        // Import races — authenticated users only; there is no request-form equivalent.
        const importBtn = document.getElementById('import-btn-clubs');
        if (importBtn) importBtn.style.display = (n >= 1 && w) ? '' : 'none';
    }

    // Edit series (one or more) — Edit when authed, Request edit otherwise.
    if (entity === 'series') {
        const editBtn = document.getElementById('edit-btn-series');
        const editReq = document.getElementById('edit-request-btn-series');
        if (editBtn) editBtn.style.display = (n >= 1 && w) ? '' : 'none';
        if (editReq) editReq.style.display = (n >= 1 && !w) ? '' : 'none';
    }

    // Ignore / Do Not Ignore (designs only) — mirrors Exclude/Include on the ignored flag.
    if (entity === 'designs')
    {
        const anyIgnored    = items.some(isItemIgnored);
        const anyUnignored  = items.some(it => !isItemIgnored(it));
        const ignoreBtn   = document.getElementById('ignore-btn-designs');
        const unignoreBtn = document.getElementById('unignore-btn-designs');
        if (ignoreBtn)   ignoreBtn.style.display   = (n >= 1 && anyUnignored) ? '' : 'none';
        if (unignoreBtn) unignoreBtn.style.display = (n >= 1 && anyIgnored)   ? '' : 'none';

        // Edit design (single selection) — Edit when authed, Request edit otherwise.
        const editBtn = document.getElementById('edit-btn-designs');
        const editReq = document.getElementById('edit-request-btn-designs');
        if (editBtn) editBtn.style.display = (n === 1 && w)  ? '' : 'none';
        if (editReq) editReq.style.display = (n === 1 && !w) ? '' : 'none';
    }

    // Exclude / Include — visible based on excluded-state of currently-selected items.
    const anyExcluded  = items.some(isItemExcluded);
    const anyIncluded  = items.some(it => !isItemExcluded(it));
    const excludeBtn = document.getElementById('exclude-btn-' + entity);
    const includeBtn = document.getElementById('include-btn-' + entity);
    if (excludeBtn) excludeBtn.style.display = (n >= 1 && anyIncluded) ? '' : 'none';
    if (includeBtn) includeBtn.style.display = (n >= 1 && anyExcluded) ? '' : 'none';

    // Flag as dubious — open to all users (no auth split); clubs has no such button.
    const dubiousBtn = document.getElementById('dubious-btn-' + entity);
    if (dubiousBtn) dubiousBtn.style.display = (n >= 1) ? '' : 'none';
}

/** Returns true if the item is currently excluded (as seen by the last list fetch). */
function isItemExcluded(item) { return !!item.excluded; }

/** Returns true if the design item is currently ignored (as seen by the last list fetch). */
function isItemIgnored(item) { return !!item.ignored; }

function clearSelection(entity) {
    state.selected[entity].clear();
    state.selectedData[entity].clear();
    updateMergeBar(entity);
    hideMergePanel(entity);
    hideExcludePanel(entity);
    hideDubiousPanel(entity);
    if (entity === 'boats') {
        hideEditPanel();
        hideBoatClubPanel();
    }
    if (entity === 'designs') { hideIgnorePanel(); hideEditDesignPanel(); }
    if (entity === 'series') hideEditSeriesPanel();
    if (entity === 'clubs') {
        hideEditClubPanel();
        hideImportClubPanel();
    }
    const panel = document.getElementById('detail-' + entity);
    if (panel) panel.classList.remove('visible');
    document.querySelectorAll('#tbody-' + entity + ' input[type=checkbox]').forEach(cb => cb.checked = false);
    document.querySelectorAll('#tbody-' + entity + ' tr.selected').forEach(tr => tr.classList.remove('selected'));
}

function showMergePanel(entity) {
    const panel = document.getElementById('merge-panel-' + entity);
    const list  = document.getElementById('merge-radio-list-' + entity);
    document.getElementById('merge-status-' + entity).textContent = '';
    list.innerHTML = '';
    const ids = Array.from(state.selected[entity]);
    ids.forEach((id, i) => {
        const item  = state.selectedData[entity].get(id);
        const label = document.createElement('label');
        label.style.display = 'block';
        label.style.margin  = '0.25rem 0';
        const radio = document.createElement('input');
        radio.type  = 'radio';
        radio.name  = 'merge-keep-' + entity;
        radio.value = id;
        if (i === 0) radio.checked = true;
        if (entity === 'boats') radio.onchange = () => loadMergeRenames();
        label.appendChild(radio);
        const desc = entity === 'boats'
            ? ' ' + esc(id) + '  —  sail: ' + esc(item.sailNumber || '') + '  name: ' + esc(item.name || '')
            : ' ' + esc(id) + '  —  ' + esc(item.canonicalName || '') + esc(item.flags || '');
        label.appendChild(document.createTextNode(desc));
        list.appendChild(label);
    });
    if (entity === 'boats') {
        const renames = document.createElement('div');
        renames.id = 'merge-renames-boats';
        list.appendChild(renames);
        keepLatestBoat(ids).then(loadMergeRenames);
    }
    panel.style.display = '';
}

/**
 * Selects, as the boat to keep, the one that raced most recently: in a rename that is the
 * boat's current name, and the others become its earlier names.
 */
async function keepLatestBoat(ids) {
    if (ids.length < 2) return;
    const plan = await fetchJson('/api/boats/merge-plan?keep=' + encodeURIComponent(ids[0])
        + '&merge=' + encodeURIComponent(ids.slice(1).join(',')));
    if (!plan || !plan.boats) return;
    let latestId = ids[0], latest = '';
    for (const b of plan.boats)
        if ((b.lastRace || '') > latest) { latest = b.lastRace; latestId = b.id; }
    const radio = document.querySelector(`#merge-radio-list-boats input[name="merge-keep-boats"][value="${CSS.escape(latestId)}"]`);
    if (radio) radio.checked = true;
}

/**
 * Fills the boat merge panel with each boat's racing period and a "Treat as rename" tick:
 * ticked, the boats are linked as one boat's identities, each name keeping its results;
 * unticked, they are merged as misspellings (their names become aliases). Ticked by default
 * when their periods do not overlap; not offered for boats of different designs.
 */
async function loadMergeRenames() {
    const div = document.getElementById('merge-renames-boats');
    if (!div) return;
    const keep = document.querySelector('#merge-radio-list-boats input[name="merge-keep-boats"]:checked');
    if (!keep) return;
    const merge = Array.from(state.selected.boats).filter(id => id !== keep.value);
    div.innerHTML = '';
    const plan = await fetchJson('/api/boats/merge-plan?keep=' + encodeURIComponent(keep.value)
        + '&merge=' + encodeURIComponent(merge.join(',')));
    if (!plan || !plan.boats) return;
    const range = b => b.firstRace ? `raced ${b.firstRace}${b.lastRace && b.lastRace !== b.firstRace ? ' to ' + b.lastRace : ''}` : 'no races';
    const rows = [...plan.boats].sort((x, y) => (x.firstRace || '').localeCompare(y.firstRace || '')).map(b =>
        `<div style="margin:0.2rem 0 0.2rem 1.5rem;font-size:0.9rem;">${esc(b.name)}: ${esc(range(b))}${b.designId ? '' : ' (no design)'}</div>`);
    const tickable = plan.sameDesign;
    div.innerHTML = `<label style="display:block;margin-top:0.5rem;font-weight:bold;font-size:0.9rem;">
            <input type="checkbox" id="merge-treat-as-rename" ${plan.looksLikeRename ? 'checked' : ''} ${tickable ? '' : 'disabled'}>
            Treat as rename</label>
        <div style="color:#777;font-size:0.85rem;margin-left:1.5rem;">${tickable
            ? 'Ticked: one boat under several names, each keeping its results (link identities). Unticked: misspellings, merged into the kept name.'
            : 'The boats have different designs: they can only be merged as misspellings.'}</div>
        ${rows.join('')}`;
}

/** True when the boat merge panel's "Treat as rename" is ticked: link identities. */
function mergeAsLink() {
    const tick = document.getElementById('merge-treat-as-rename');
    return !!(tick && tick.checked && !tick.disabled);
}

function hideMergePanel(entity) {
    const panel = document.getElementById('merge-panel-' + entity);
    if (panel) panel.style.display = 'none';
}

document.addEventListener('pf:authready', () => {
    loadList(state.activeTab, 0);
    applyMergeAuthState();
});

let requestEmail = '';

const ALL_ENTITIES = ['boats', 'designs', 'clubs', 'series', 'races'];

function syncRequestEmail(value) {
    requestEmail = value;
    // Keep all email inputs in sync
    const ids = ['edit-email', 'edit-email-designs', 'edit-request-email-clubs'];
    ALL_ENTITIES.forEach(e => {
        ids.push('merge-email-' + e);
        ids.push('exclude-email-' + e);
        ids.push('dubious-email-' + e);
    });
    ids.forEach(id => {
        const el = document.getElementById(id);
        if (el && el !== document.activeElement) el.value = value;
    });
}

function applyMergeAuthState() {
    const w = isWriteAllowed();
    // Merge panels only exist for boats/designs; exclude panels exist for all entities.
    ['boats', 'designs'].forEach(entity => {
        applyPanelAuthState(entity, 'merge', w);
    });
    ALL_ENTITIES.forEach(entity => applyPanelAuthState(entity, 'exclude', w));
    applyPanelAuthState('designs', 'ignore', w);
    ALL_ENTITIES.forEach(updateMergeBar);

    const editSaveBtn  = document.getElementById('edit-save-btn');
    const editReqBtn   = document.getElementById('edit-request-btn');
    const editEmailRow = document.getElementById('edit-email-row');
    const editMsgRow   = document.getElementById('edit-message-row');
    if (editSaveBtn)  editSaveBtn.style.display  = w ? '' : 'none';
    if (editReqBtn)   editReqBtn.style.display   = w ? 'none' : '';
    if (editEmailRow) editEmailRow.style.display = w ? 'none' : '';
    if (editMsgRow)   editMsgRow.style.display   = w ? 'none' : '';

    // Edit-club panel (bulk boats)
    const ecSave = document.getElementById('edit-club-save-btn');
    const ecReq = document.getElementById('edit-club-request-save-btn');
    const ecEmail = document.getElementById('edit-club-email-row');
    const ecMsg = document.getElementById('edit-club-message-row');
    if (ecSave) ecSave.style.display = w ? '' : 'none';
    if (ecReq) ecReq.style.display = w ? 'none' : '';
    if (ecEmail) ecEmail.style.display = w ? 'none' : '';
    if (ecMsg) ecMsg.style.display = w ? 'none' : '';

    // Edit-design panel: same auth pattern but with design-scoped ids.
    const edSave = document.getElementById('edit-design-save-btn');
    const edReq  = document.getElementById('edit-design-request-btn');
    const edEmail = document.getElementById('edit-design-email-row');
    const edMsg   = document.getElementById('edit-design-message-row');
    if (edSave)  edSave.style.display  = w ? '' : 'none';
    if (edReq)   edReq.style.display   = w ? 'none' : '';
    if (edEmail) edEmail.style.display = w ? 'none' : '';
    if (edMsg)   edMsg.style.display   = w ? 'none' : '';

    // Edit-club panel
    const ecSave2 = document.getElementById('edit-club-save-btn');
    const ecReq2 = document.getElementById('edit-club-request-btn');
    const ecEmail2 = document.getElementById('edit-club-email-row');
    const ecMsg2 = document.getElementById('edit-club-message-row');
    if (ecSave2) ecSave2.style.display = w ? '' : 'none';
    if (ecReq2) ecReq2.style.display = w ? 'none' : '';
    if (ecEmail2) ecEmail2.style.display = w ? 'none' : '';
    if (ecMsg2) ecMsg2.style.display = w ? 'none' : '';

    const copyEmailsBtn = document.getElementById('copy-emails-btn');
    if (copyEmailsBtn) copyEmailsBtn.style.display = w ? '' : 'none';

    // Pre-populate email fields with remembered value
    if (!w) {
        const ids = ['edit-email', 'edit-email-designs', 'edit-club-email', 'edit-request-email-clubs'];
        ALL_ENTITIES.forEach(e => {
            ids.push('merge-email-' + e);
            ids.push('exclude-email-' + e);
        });
        ids.forEach(id => {
            const el = document.getElementById(id);
            if (el) el.value = requestEmail;
        });
    }
}

/** Show/hide the auth vs request confirm buttons and email/message rows in a panel. */
function applyPanelAuthState(entity, kind, writeAllowed) {
    const confirmBtn    = document.getElementById(kind + '-confirm-' + entity);
    const reqConfirmBtn = document.getElementById(kind + '-request-confirm-' + entity);
    const emailRow      = document.getElementById(kind + '-email-row-' + entity);
    const msgRow        = document.getElementById(kind + '-message-row-' + entity);
    if (confirmBtn)    confirmBtn.style.display    = writeAllowed ? '' : 'none';
    if (reqConfirmBtn) reqConfirmBtn.style.display = writeAllowed ? 'none' : '';
    if (emailRow)      emailRow.style.display      = writeAllowed ? 'none' : '';
    if (msgRow)        msgRow.style.display        = writeAllowed ? 'none' : '';
}

async function performMerge(entity) {
    if (!isWriteAllowed()) return;
    const keepRadio = document.querySelector('#merge-radio-list-' + entity + ' input[name="merge-keep-' + entity + '"]:checked');
    if (!keepRadio) return;
    const keepId   = keepRadio.value;
    const mergeIds = Array.from(state.selected[entity]).filter(id => id !== keepId);
    const statusEl = document.getElementById('merge-status-' + entity);
    statusEl.textContent = 'Merging…';

    const link = entity === 'boats' && mergeAsLink();
    const result = await fetchJson('/api/' + entity + '/merge', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ keepId, mergeIds, ...(entity === 'boats' && { link }) })
    });

    if (!result) {
        statusEl.textContent = 'Merge failed — see console.';
        return;
    }
    if (entity === 'boats') {
        statusEl.textContent = result.linked
            ? 'Linked: one boat with each name as an identity.'
            : 'Merged. Updated ' + result.updatedRaces + ' race(s), ' + result.updatedFinishers + ' finisher record(s).';
    } else {
        statusEl.textContent = 'Merged. Updated ' + result.updatedBoats + ' boat(s).';
    }
    clearSelection(entity);
    hideMergePanel(entity);
    await loadList(entity, 0);
    if (entity === 'boats') await showBoat(result.keptId || keepId);
}

/**
 * Selects a boat and opens its detail, scrolling its row into view when the list shows it.
 * The row data comes from the list, or from a search by id when the current filters hide it.
 */
async function showBoat(boatId) {
    let item = state.navItems.boats?.find(i => i.id === boatId && !i.aliasOf);
    if (!item) {
        const r = await fetchJson('/api/boats?q=' + encodeURIComponent(boatId) + '&size=50');
        item = r?.items?.find(i => i.id === boatId && !i.aliasOf);
    }
    if (!item) return;
    selectOnly('boats', item);
    loadDetail('boats', boatId, item);
    rowOf('boats', boatId)?.scrollIntoView({ block: 'nearest' });
}

// ---- Merge request (read-only users) ----

async function requestMerge(entity) {
    const keepRadio = document.querySelector('#merge-radio-list-' + entity + ' input[name="merge-keep-' + entity + '"]:checked');
    if (!keepRadio) return;
    const keepId   = keepRadio.value;
    const mergeIds = Array.from(state.selected[entity]).filter(id => id !== keepId);
    const statusEl = document.getElementById('merge-status-' + entity);
    statusEl.textContent = 'Submitting request…';

    const email = document.getElementById('merge-email-' + entity)?.value.trim() || '';
    const message = document.getElementById('merge-message-' + entity)?.value.trim() || '';
    const result = await fetchJson('/api/' + entity + '/merge-request', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ keepId, mergeIds, ...(entity === 'boats' && { link: mergeAsLink() }),
            ...(email && { email }), ...(message && { message }) })
    });

    if (result && result.ok) {
        clearSelection(entity);
    } else {
        statusEl.textContent = 'Failed to record request — see console.';
    }
}

// ---- Exclude / Include (selection-based, all entities) ----

let excludeIntent = {};   // per-entity: true = exclude, false = include

function showExcludePanel(entity, doExclude) {
    excludeIntent[entity] = doExclude;
    const panel = document.getElementById('exclude-panel-' + entity);
    const list  = document.getElementById('exclude-list-' + entity);
    const title = document.getElementById('exclude-panel-title-' + entity);
    document.getElementById('exclude-status-' + entity).textContent = '';
    // Only act on items that need the transition (not already in target state)
    const targetItems = Array.from(state.selectedData[entity].values())
        .filter(it => isItemExcluded(it) !== doExclude);
    const verb = doExclude ? 'Exclude' : 'Include';
    const noun = entity === 'series' ? 'series'
               : (ENTITY_NOUNS[entity] + (targetItems.length !== 1 ? 's' : ''));
    title.textContent = verb + ' ' + targetItems.length + ' ' + noun + '?';
    list.innerHTML = '';
    targetItems.forEach(it => {
        const line = document.createElement('div');
        line.style.fontFamily = 'monospace';
        line.style.fontSize   = '0.9rem';
        line.textContent = describeItem(entity, it);
        list.appendChild(line);
    });
    panel.style.display = '';
    // Auth-dependent visibility of confirm buttons / email row
    applyPanelAuthState(entity, 'exclude', isWriteAllowed());
    // The message textarea serves two purposes:
    //   - For non-write users (request flow), it's the email message — always shown.
    //   - For write users, it's the operator-supplied exclusion reason — show when EXCLUDING
    //     (and hide when including, since including doesn't carry a reason).
    const msgRow = document.getElementById('exclude-message-row-' + entity);
    if (msgRow) msgRow.style.display = (!isWriteAllowed() || doExclude) ? '' : 'none';
    // Clear the textarea so the previous exclusion's reason doesn't auto-carry over.
    const msgInput = document.getElementById('exclude-message-' + entity);
    if (msgInput) msgInput.value = '';
}

function hideExcludePanel(entity) {
    const panel = document.getElementById('exclude-panel-' + entity);
    if (panel) panel.style.display = 'none';
}

function describeItem(entity, item) {
    switch (entity) {
        case 'boats':   return item.id + '  —  sail: ' + (item.sailNumber || '') + '  name: ' + (item.name || '');
        case 'designs': return item.id + '  —  ' + (item.canonicalName || '') + (item.flags || '');
        case 'clubs':   return item.id + '  —  ' + (item.shortName || '') + (item.longName ? ' (' + item.longName + ')' : '');
        case 'series':  return item.id + '  —  ' + (item.name || '');
        case 'races':   return item.id + '  —  ' + (item.date || '') + '  ' + (item.name || '');
        default:        return item.id;
    }
}

/** Build the body payload for a POST to /api/{entity}/exclude or /exclude-request. */
function buildExcludeBody(entity, intent) {
    const items = Array.from(state.selectedData[entity].values())
        .filter(it => isItemExcluded(it) !== intent);
    const payload = { excluded: intent };
    if (entity === 'series') payload.names = items.map(it => it.name).filter(Boolean);
    else                     payload.ids   = items.map(it => it.id).filter(Boolean);
    // When excluding (intent=true), capture the operator's reason from the panel textarea.
    // The same textarea is reused for the non-write-user 'exclude-request' message; for the
    // write path we persist its contents on each excluded entry.
    if (intent) {
        const reason = document.getElementById('exclude-message-' + entity)?.value.trim() || '';
        if (reason) payload.reason = reason;
    }
    return payload;
}

async function performExclude(entity) {
    if (!isWriteAllowed()) return;
    const intent = !!excludeIntent[entity];
    const statusEl = document.getElementById('exclude-status-' + entity);
    const body = buildExcludeBody(entity, intent);
    const keyCount = (body.ids || body.names || []).length;
    if (keyCount === 0) { hideExcludePanel(entity); return; }
    statusEl.textContent = (intent ? 'Excluding' : 'Including') + '…';

    const result = await fetchJson('/api/' + entity + '/exclude', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body)
    });
    if (!result || !result.ok) {
        statusEl.textContent = 'Failed — see console.';
        return;
    }
    clearSelection(entity);
    hideExcludePanel(entity);
    loadList(entity, 0);
}

async function requestExclude(entity) {
    const intent = !!excludeIntent[entity];
    const statusEl = document.getElementById('exclude-status-' + entity);
    const email = document.getElementById('exclude-email-' + entity)?.value.trim() || '';
    const message = document.getElementById('exclude-message-' + entity)?.value.trim() || '';
    const body = buildExcludeBody(entity, intent);
    const keyCount = (body.ids || body.names || []).length;
    if (keyCount === 0) { hideExcludePanel(entity); return; }
    if (email) body.email = email;
    if (message) body.message = message;
    statusEl.textContent = 'Submitting request…';
    const result = await fetchJson('/api/' + entity + '/exclude-request', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body)
    });
    if (result && result.ok) {
        statusEl.textContent = 'Request recorded.';
        clearSelection(entity);
        hideExcludePanel(entity);
    } else {
        statusEl.textContent = 'Failed to record request — see console.';
    }
}

// ---- Flag as dubious (boats / designs / series / races) ----

/** Opens the confirmation panel listing the selected records to be flagged as dubious. */
function showDubiousPanel(entity) {
    const panel = document.getElementById('dubious-panel-' + entity);
    const list = document.getElementById('dubious-list-' + entity);
    const title = document.getElementById('dubious-panel-title-' + entity);
    if (!panel) return;
    document.getElementById('dubious-status-' + entity).textContent = '';
    const items = Array.from(state.selectedData[entity].values());
    const noun = entity === 'series' ? 'series'
        : (ENTITY_NOUNS[entity] + (items.length !== 1 ? 's' : ''));
    title.textContent = 'Flag ' + items.length + ' ' + noun + ' as dubious?';
    list.innerHTML = '';
    items.forEach(it => {
        const line = document.createElement('div');
        line.style.fontFamily = 'monospace';
        line.style.fontSize = '0.9rem';
        line.textContent = describeItem(entity, it);
        list.appendChild(line);
    });
    const msgInput = document.getElementById('dubious-message-' + entity);
    if (msgInput) msgInput.value = '';
    panel.style.display = '';
}

function hideDubiousPanel(entity) {
    const panel = document.getElementById('dubious-panel-' + entity);
    if (panel) panel.style.display = 'none';
}

/** Records a "dubious" flag for the selected records in the user-requests log. */
async function submitDubious(entity) {
    const statusEl = document.getElementById('dubious-status-' + entity);
    const ids = Array.from(state.selectedData[entity].values())
        .map(it => it.id).filter(Boolean);
    if (ids.length === 0) {
        hideDubiousPanel(entity);
        return;
    }
    const body = {ids};
    const email = document.getElementById('dubious-email-' + entity)?.value.trim() || '';
    const message = document.getElementById('dubious-message-' + entity)?.value.trim() || '';
    if (email) body.email = email;
    if (message) body.message = message;
    statusEl.textContent = 'Submitting…';
    const result = await fetchJson('/api/' + entity + '/dubious-request', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(body)
    });
    if (result && result.ok) {
        statusEl.textContent = 'Flag recorded for admin review.';
        clearSelection(entity);
        hideDubiousPanel(entity);
    } else {
        statusEl.textContent = 'Failed to record — see console.';
    }
}

// ---- Ignore / Do-Not-Ignore (designs only) ----

let ignoreIntent = true;

function showIgnorePanel(doIgnore) {
    ignoreIntent = doIgnore;
    const panel = document.getElementById('ignore-panel-designs');
    const list  = document.getElementById('ignore-list-designs');
    const title = document.getElementById('ignore-panel-title-designs');
    const warn  = document.getElementById('ignore-warning-designs');
    document.getElementById('ignore-status-designs').textContent = '';
    // Only act on designs whose state needs to flip.
    const targets = Array.from(state.selectedData.designs.values())
        .filter(it => isItemIgnored(it) !== doIgnore);
    const n = targets.length;
    const verb = doIgnore ? 'Ignore' : 'Do not ignore';
    title.textContent = verb + ' ' + n + ' design' + (n !== 1 ? 's' : '') + '?';
    list.innerHTML = '';
    targets.forEach(it => {
        const line = document.createElement('div');
        line.style.fontFamily = 'monospace';
        line.style.fontSize   = '0.9rem';
        const boats = it.boats != null ? it.boats : 0;
        line.textContent = it.id + '  —  ' + (it.canonicalName || '') + (it.flags || '') + '   (' + boats + ' boat' + (boats !== 1 ? 's' : '') + ')';
        list.appendChild(line);
    });
    if (doIgnore) {
        const total = targets.reduce((acc, it) => acc + (it.boats || 0), 0);
        warn.textContent = total > 0
            ? 'This will strip the design from ' + total + ' boat' + (total !== 1 ? 's' : '')
                + '; where a designless record already exists at the same sail+name, the two will be merged.'
            : '';
        warn.style.display = total > 0 ? '' : 'none';
    } else {
        warn.textContent = 'Un-ignoring a design does not restore boats that were already de-designed by a previous ignore.';
        warn.style.display = '';
    }
    panel.style.display = '';
    applyPanelAuthState('designs', 'ignore', isWriteAllowed());
}

function hideIgnorePanel() {
    const panel = document.getElementById('ignore-panel-designs');
    if (panel) panel.style.display = 'none';
}

function buildIgnoreBody() {
    const ids = Array.from(state.selectedData.designs.values())
        .filter(it => isItemIgnored(it) !== ignoreIntent)
        .map(it => it.id)
        .filter(Boolean);
    return { ids, ignored: ignoreIntent };
}

async function performIgnore() {
    if (!isWriteAllowed()) return;
    const statusEl = document.getElementById('ignore-status-designs');
    const body = buildIgnoreBody();
    if (body.ids.length === 0) { hideIgnorePanel(); return; }
    statusEl.textContent = (ignoreIntent ? 'Ignoring' : 'Un-ignoring') + '…';
    const result = await fetchJson('/api/designs/ignore', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body)
    });
    if (!result || !result.ok) {
        statusEl.textContent = 'Failed — see console.';
        return;
    }
    clearSelection('designs');
    hideIgnorePanel();
    loadList('designs', 0);
}

async function requestIgnore() {
    const statusEl = document.getElementById('ignore-status-designs');
    const email = document.getElementById('ignore-email-designs')?.value.trim() || '';
    const message = document.getElementById('ignore-message-designs')?.value.trim() || '';
    const body = buildIgnoreBody();
    if (body.ids.length === 0) { hideIgnorePanel(); return; }
    if (email) body.email = email;
    if (message) body.message = message;
    statusEl.textContent = 'Submitting request…';
    const result = await fetchJson('/api/designs/ignore-request', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body)
    });
    if (result && result.ok) {
        statusEl.textContent = 'Request recorded.';
        clearSelection('designs');
        hideIgnorePanel();
    } else {
        statusEl.textContent = 'Failed to record request — see console.';
    }
}

// ---- Edit boat ----

let editingBoatId = null;
let editChoicesLoaded = false;

/** Cached {id, shortName, longName} entries for the club selector. */
let editClubCatalogue = [];

async function loadEditChoices() {
    if (editChoicesLoaded) return;
    editChoicesLoaded = true;

    // showExcluded=true so a boat can be reassigned to an excluded design (e.g. a
    // catalogue-deprecated class that still has legacy boats). Ignored designs stay out:
    // the /api/designs response carries an `ignored` flag per row that we filter here.
    const [designsResp, clubsResp] = await Promise.all([
        fetchJson('/api/designs?size=9999&sort=canonicalName&dir=asc&showExcluded=true'),
        fetchJson('/api/clubs?size=9999&sort=shortName&dir=asc')
    ]);

    const designSel = document.getElementById('edit-boat-design');
    if (designsResp && designsResp.items) {
        const opts = designsResp.items
            .filter(d => !d.ignored)
            .map(d => {
                const o = document.createElement('option');
                o.value = d.id;
                o.textContent = (d.canonicalName || d.id) + (d.flags || '');
                return o;
            });
        // Preserve current selection while replacing options
        const cur = designSel.value;
        designSel.replaceChildren(...opts);
        designSel.value = cur;
    }

    if (clubsResp && clubsResp.items) {
        editClubCatalogue = clubsResp.items.map(c => ({
            id: c.id,
            shortName: c.shortName || '',
            longName: c.longName || ''
        }));
    }

    // The simple single-club selector used by the bulk-edit panel still exists.
    const clubSel = document.getElementById('edit-club-select');
    if (clubSel && clubsResp && clubsResp.items) {
        const noClubOpt = document.createElement('option');
        noClubOpt.value = '';
        noClubOpt.textContent = '— No Club —';
        const opts = clubsResp.items.map(c => {
            const o = document.createElement('option');
            o.value = c.id;
            o.textContent = c.shortName ? `${c.shortName} — ${c.id}` : c.id;
            return o;
        });
        const cur = clubSel.value;
        clubSel.replaceChildren(noClubOpt, ...opts);
        clubSel.value = cur;
    }
}

/** "SHORT — id" for a club id, from the edit catalogue. */
function editClubLabel(id) {
    const meta = editClubCatalogue.find(c => c.id === id);
    return meta && meta.shortName ? `${meta.shortName} — ${id}` : id;
}

/** Opens the edit panel for the single currently-selected boat. */
function showEditPanel() {
    const ids = Array.from(state.selected.boats);
    if (ids.length !== 1) return;
    const item = state.selectedData.boats.get(ids[0]);
    if (!item) return;
    editingBoatId = item.id;
    const title = document.getElementById('edit-panel-title');
    if (title) title.textContent = isWriteAllowed() ? ('Edit Boat ' + item.id)
                                                    : ('Request edit for Boat ' + item.id);
    document.getElementById('edit-boat-modified').checked = !!item.modified;
    document.getElementById('edit-boat-links').value = linksToText(item.links);
    // Populate selects before setting value so the option exists
    loadEditChoices().then(() => {
        document.getElementById('edit-boat-design').value = item.designId || '';
        renderEditBoatIdentities();
    });
    document.getElementById('edit-boat-design').value = item.designId || '';
    loadEditBoatAliases(item.id);
    document.getElementById('edit-status-boats').textContent = '';
    document.getElementById('edit-panel-boats').style.display = '';
    applyMergeAuthState();
}

/** The identities of the boat being edited, as loaded (with edits held until Save). */
let editingBoatIdentities = [];

/**
 * Fills the edit panel's Identities: each sail number and name the boat raced under, oldest
 * first, with when it raced, its sail number and name (editable: a rename), optional from/until
 * dates, its clubs, its aliases (other sail numbers and names it was entered as, which future
 * imports match) and a radio for the current identity (the boat's name). An identity other
 * than the one the panel was opened for can be unlinked into a boat of its own.
 */
async function loadEditBoatAliases(boatId) {
    const div = document.getElementById('edit-boat-aliases');
    if (!div) return;
    div.innerHTML = '';
    editingBoatIdentities = [];
    const identities = await fetchJson('/api/boats/' + encodeURIComponent(boatId) + '/identities');
    if (editingBoatId !== boatId) return;
    editingBoatIdentities = (Array.isArray(identities) ? identities : []).map(i => ({
        ...i, editSail: i.sailNumber || '', editName: i.name || '',
        editFrom: i.from || '', editUntil: i.until || '',
        editClubIds: [...(i.clubIds || [])],
        editAliases: (i.aliases || []).map(a => ({ sailNumber: a.sailNumber || null, name: a.name || null }))
    }));
    renderEditBoatIdentities();
}

/** Keeps what has been typed so far across a re-render. */
function captureEditIdentityDates() {
    const v = id => document.getElementById(id)?.value;
    editingBoatIdentities.forEach((i, k) => {
        i.editSail = v('edit-identity-sail-' + k) ?? i.editSail;
        i.editName = v('edit-identity-name-' + k) ?? i.editName;
        i.editFrom = v('edit-identity-from-' + k) ?? i.editFrom;
        i.editUntil = v('edit-identity-until-' + k) ?? i.editUntil;
    });
}

/** Re-renders after an edit made by {@code change}, keeping what was typed. */
function editIdentity(change) {
    captureEditIdentityDates();
    change();
    renderEditBoatIdentities();
}

function renderEditBoatIdentities() {
    const div = document.getElementById('edit-boat-aliases');
    if (!div) return;
    const currentKey = document.querySelector('#edit-boat-aliases input[name="edit-identity-current"]:checked')?.value;
    const chip = (text, onclick, title) => `<span style="white-space:nowrap;margin-right:0.4rem;">${text}
        <button type="button" title="${title}" onclick="editIdentity(() => ${onclick})">✕</button></span>`;
    const lbl = 'color:#777;padding-right:0.5rem;vertical-align:top;padding-top:3px;';
    const cards = editingBoatIdentities.map((i, k) => {
        const isCurrent = currentKey != null ? currentKey === String(k) : i.current;
        const clubs = i.editClubIds.map((c, n) =>
            `<span style="white-space:nowrap;margin-right:0.4rem;font-family:monospace;">${esc(editClubLabel(c))}${n === 0 && i.editClubIds.length > 1 ? ' (primary)' : ''}
             ${n > 0 ? `<button type="button" title="Make primary" onclick="editIdentity(() => editingBoatIdentities[${k}].editClubIds.unshift(...editingBoatIdentities[${k}].editClubIds.splice(${n}, 1)))">↑</button>` : ''}
             <button type="button" title="Remove this club" onclick="editIdentity(() => editingBoatIdentities[${k}].editClubIds.splice(${n}, 1))">✕</button></span>`).join('');
        const clubOpts = editClubCatalogue.filter(c => !i.editClubIds.includes(c.id))
            .map(c => `<option value="${esc(c.id)}">${esc(editClubLabel(c.id))}</option>`).join('');
        const aliases = i.editAliases.map((al, n) =>
            chip(aliasText(al), `editingBoatIdentities[${k}].editAliases.splice(${n}, 1)`, 'Remove this alias')).join('');
        const unlink = i.id === editingBoatId ? ''
            : `<button type="button" onclick="unlinkEditIdentity(${k})" title="Make this name a boat of its own, with its results">Unlink</button>`;
        return `<div style="border:1px solid #ddd;border-radius:4px;padding:0.4rem 0.6rem;margin-bottom:0.4rem;background:#fff;">
          <div style="display:flex;gap:0.5rem;align-items:center;flex-wrap:wrap;">
            <label title="The boat's current name"><input type="radio" name="edit-identity-current" value="${k}"${isCurrent ? ' checked' : ''}> current</label>
            <input type="text" id="edit-identity-sail-${k}" value="${esc(i.editSail)}" placeholder="Sail #" style="width:6em;font-family:monospace;" title="Sail #">
            <input type="text" id="edit-identity-name-${k}" value="${esc(i.editName)}" placeholder="Name" style="width:14em;font-family:monospace;${i.id === editingBoatId ? 'font-weight:bold;' : ''}" title="Name">
            <span style="color:#777;font-size:0.85em;">${identityWhen(i)}${i.races ? ', ' + i.races + ' races' : ''}</span>
            <span style="flex:1"></span>${unlink}
          </div>
          <table style="border-collapse:collapse;margin-top:0.3rem;">
            <tr><td style="${lbl}">Dates:</td><td>
              <input type="date" id="edit-identity-from-${k}" value="${esc(i.editFrom)}" title="From"> to
              <input type="date" id="edit-identity-until-${k}" value="${esc(i.editUntil)}" title="Until"></td></tr>
            <tr><td style="${lbl}">Clubs:</td><td>${clubs || '<span style="color:#888;">— no clubs —</span> '}
              <select id="edit-identity-club-${k}" style="font-family:monospace;max-width:16em;"><option value="">— add a club —</option>${clubOpts}</select>
              <button type="button" onclick="addEditIdentityClub(${k})">Add</button></td></tr>
            <tr><td style="${lbl}">Aliases:</td><td>${aliases}
              <span style="white-space:nowrap;"><input type="text" id="edit-alias-sail-${k}" placeholder="Sail #" style="width:5em">
              <input type="text" id="edit-alias-name-${k}" placeholder="Name" style="width:8em">
              <button type="button" onclick="addEditIdentityAlias(${k})">Add</button></span></td></tr>
          </table></div>`;
    }).join('');
    div.innerHTML = cards + `<div style="color:#777;">Changing a sail # or name renames that identity: its results
          follow, and the old one becomes an alias. Dates are optional (blank: as raced). Clubs set here are kept
          as set. An alias is another sail # and/or name this identity was entered as; aliases affect future
          imports only. Changes apply on Save.</div>`;
}

function addEditIdentityClub(k) {
    const id = document.getElementById('edit-identity-club-' + k)?.value;
    if (!id) return;
    editIdentity(() => editingBoatIdentities[k].editClubIds.push(id));
}

function addEditIdentityAlias(k) {
    const v = id => document.getElementById(id)?.value.trim() || '';
    const alias = { sailNumber: v('edit-alias-sail-' + k) || null, name: v('edit-alias-name-' + k) || null };
    if (!alias.sailNumber && !alias.name) return;
    editIdentity(() => editingBoatIdentities[k].editAliases.push(alias));
}

async function unlinkEditIdentity(k) {
    const i = editingBoatIdentities[k];
    if (!i || !confirm(`Make ${i.name} a boat of its own, with its ${i.races || 0} results?`)) return;
    const r = await fetchJson('/api/boats/unlink', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ identityId: i.id })
    });
    if (!r || !r.ok) {
        document.getElementById('edit-status-boats').textContent = 'Unlink failed: ' + ((r && r.error) || 'see console');
        return;
    }
    document.getElementById('edit-status-boats').textContent = i.name + ' is now a boat of its own.';
    loadEditBoatAliases(editingBoatId);
    loadList('boats', 0);
}

/**
 * The identity edits to send on Save: {current, identities: [{id, from, until, aliases,
 * clubIds?, sailNumber?, name?}]}, or null if nothing changed.
 */
function editedIdentities() {
    if (editingBoatIdentities.length === 0) return null;
    captureEditIdentityDates();
    const key = (a) => (a.sailNumber || '') + '|' + (a.name || '');
    const changed = [];
    editingBoatIdentities.forEach(i => {
        const sameAliases = JSON.stringify((i.aliases || []).map(key)) === JSON.stringify(i.editAliases.map(key));
        const sameClubs = JSON.stringify(i.clubIds || []) === JSON.stringify(i.editClubIds);
        const renamed = i.editSail.trim() !== (i.sailNumber || '') || i.editName.trim() !== (i.name || '');
        if ((i.from || '') !== i.editFrom || (i.until || '') !== i.editUntil || !sameAliases || !sameClubs || renamed)
            changed.push({ id: i.id, from: i.editFrom || null, until: i.editUntil || null, aliases: i.editAliases,
                ...(!sameClubs && { clubIds: i.editClubIds }),
                ...(renamed && { sailNumber: i.editSail.trim(), name: i.editName.trim() }) });
    });
    const k = document.querySelector('#edit-boat-aliases input[name="edit-identity-current"]:checked')?.value;
    const picked = k != null ? editingBoatIdentities[Number(k)] : null;
    const current = picked && !picked.current ? picked.id : null;
    return changed.length === 0 && !current ? null : { current, identities: changed };
}

async function showBoatClubPanel() {
    const panel = document.getElementById('edit-club-panel-boats');
    const sel = document.getElementById('edit-club-select');
    const ids = Array.from(state.selected.boats);
    const title = document.getElementById('edit-club-panel-title');
    if (title) title.textContent = `Edit Club for ${ids.length} selected boat${ids.length !== 1 ? 's' : ''}`;
    document.getElementById('edit-club-status').textContent = '';

    // Populate club selector with No Club + all clubs
    const clubsResp = await fetchJson('/api/clubs?limit=500');
    const noClubOpt = document.createElement('option');
    noClubOpt.value = '';
    noClubOpt.textContent = '— No Club —';
    const opts = (clubsResp && clubsResp.items ? clubsResp.items : []).map(c => {
        const o = document.createElement('option');
        o.value = c.id;
        o.textContent = c.shortName ? `${c.shortName} — ${c.id}` : c.id;
        return o;
    });
    sel.replaceChildren(noClubOpt, ...opts);

    // Pre-select common club if all selected boats share one
    const clubs = ids.map(id => (state.selectedData.boats.get(id) || {}).clubId || '');
    const common = clubs.every(c => c === clubs[0]) ? clubs[0] : '';
    sel.value = common;

    applyMergeAuthState();
    panel.style.display = '';
}

function hideBoatClubPanel() {
    const panel = document.getElementById('edit-club-panel-boats');
    if (panel) panel.style.display = 'none';
}

async function saveBoatClubBulk() {
    if (!isWriteAllowed()) return;
    const ids = Array.from(state.selected.boats);
    const clubId = document.getElementById('edit-club-select').value.trim() || null;
    const statusEl = document.getElementById('edit-club-status');
    statusEl.textContent = `Saving ${ids.length} boat${ids.length !== 1 ? 's' : ''}…`;

    let saved = 0, failed = 0;
    for (const boatId of ids) {
        const result = await fetchJson('/api/boats/edit', {
            method: 'POST',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({boatId, clubId})
        });
        if (result && result.ok) saved++;
        else failed++;
    }

    statusEl.textContent = failed === 0
        ? `Saved ${saved} boat${saved !== 1 ? 's' : ''}.`
        : `${saved} saved, ${failed} failed — see console.`;
    clearSelection('boats');
    loadList('boats', 0);
}

async function requestBoatClubBulk() {
    const ids = Array.from(state.selected.boats);
    const clubId = document.getElementById('edit-club-select').value.trim() || null;
    const email = document.getElementById('edit-club-email')?.value.trim() || '';
    const message = document.getElementById('edit-club-message')?.value.trim() || '';
    const statusEl = document.getElementById('edit-club-status');
    statusEl.textContent = `Submitting request for ${ids.length} boat${ids.length !== 1 ? 's' : ''}…`;

    let sent = 0, failed = 0;
    for (const boatId of ids) {
        const result = await fetchJson('/api/boats/edit-request', {
            method: 'POST',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({boatId, clubId, ...(email && {email}), ...(message && {message})})
        });
        if (result && result.ok) sent++;
        else failed++;
    }

    statusEl.textContent = failed === 0
        ? `Request submitted for ${sent} boat${sent !== 1 ? 's' : ''}.`
        : `${sent} submitted, ${failed} failed — see console.`;
    if (failed === 0) clearSelection('boats');
}

async function saveBoatEdit() {
    if (!isWriteAllowed() || !editingBoatId) return;
    const statusEl = document.getElementById('edit-status-boats');
    statusEl.textContent = 'Saving…';

    // Identity edits first (names, dates, clubs, aliases, current), while the identity IDs
    // they name are unchanged; the edit below may change the design, re-keying them.
    const identityEdits = editedIdentities();
    if (identityEdits) {
        const r = await fetchJson('/api/boats/identities', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ boatId: editingBoatId, ...identityEdits })
        });
        if (!r || !r.ok) {
            statusEl.textContent = 'Save failed: ' + ((r && r.error) || 'see console');
            return;
        }
    }

    const body = {
        boatId: editingBoatId,
        designId: document.getElementById('edit-boat-design').value.trim(),
        modified: document.getElementById('edit-boat-modified').checked,
        links: textToLinks(document.getElementById('edit-boat-links').value)
    };

    const result = await fetchJson('/api/boats/edit', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body)
    });

    if (!result || !result.ok) {
        statusEl.textContent = 'Save failed: ' + ((result && result.error) || 'see console');
        return;
    }

    let msg = 'Saved.';
    if (result.idChanged) msg += ' ID changed to ' + result.newBoatId + '.';
    if (result.updatedRaces > 0) msg += ' Updated ' + result.updatedRaces + ' race(s).';
    statusEl.textContent = msg;
    clearSelection('boats');
    loadList('boats', 0);
    if (result.newBoatId) loadDetail('boats', result.newBoatId);
}

async function requestBoatEdit() {
    if (!editingBoatId) return;
    const statusEl = document.getElementById('edit-status-boats');
    statusEl.textContent = 'Submitting request…';

    const email = document.getElementById('edit-email')?.value.trim() || '';
    const message = document.getElementById('edit-message')?.value.trim() || '';
    const body = {
        boatId: editingBoatId,
        designId: document.getElementById('edit-boat-design').value.trim(),
        modified: document.getElementById('edit-boat-modified').checked,
        links: textToLinks(document.getElementById('edit-boat-links').value),
        identities: editedIdentities(),
        ...(email && { email }),
        ...(message && { message })
    };

    const result = await fetchJson('/api/boats/edit-request', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body)
    });

    if (result && result.ok) {
        statusEl.textContent = 'Request recorded.';
        clearSelection('boats');
    } else {
        statusEl.textContent = 'Failed to record request — see console.';
    }
}

// ---- Edit design ----

let editingDesignId = null;

function showEditDesignPanel() {
    const ids = Array.from(state.selected.designs);
    if (ids.length !== 1) return;
    const item = state.selectedData.designs.get(ids[0]);
    if (!item) return;
    editingDesignId = item.id;
    const title = document.getElementById('edit-panel-title-designs');
    title.textContent = isWriteAllowed()
        ? ('Edit Design ' + item.id)
        : ('Request edit for Design ' + item.id);
    document.getElementById('edit-design-id').value   = item.id || '';
    document.getElementById('edit-design-name').value = item.canonicalName || '';
    const nsBox = document.getElementById('edit-design-no-spinnaker');
    if (nsBox) nsBox.checked = !!item.noSpinnaker;
    const odBox = document.getElementById('edit-design-one-design');
    if (odBox) odBox.checked = !!item.oneDesign;
    const yearInput = document.getElementById('edit-design-year');
    if (yearInput) {
        yearInput.value = item.designYear != null ? item.designYear : '';
        // With no manual year, show the derived one (from certificates) greyed as a hint
        yearInput.placeholder = item.designYear == null && item.year != null ? item.year : '';
        yearInput.title = item.designYear == null && item.yearSource ? item.year + ': ' + item.yearSource : '';
    }
    document.getElementById('edit-design-links').value = linksToText(item.links);
    const boats = item.boats != null ? item.boats : 0;
    const warn = document.getElementById('edit-design-warning');
    warn.textContent = boats > 0
        ? 'Changing the ID will rename ' + boats + ' boat' + (boats !== 1 ? 's' : '')
          + ' of this design; an alias entry will be added so future imports still resolve correctly.'
        : '';
    document.getElementById('edit-status-designs').textContent = '';
    document.getElementById('edit-panel-designs').style.display = '';
    applyPanelAuthState('designs', 'edit-design', isWriteAllowed());
}

function hideEditPanel() {
    const panel = document.getElementById('edit-panel-boats');
    if (panel) panel.style.display = 'none';
    editingBoatId = null;
}

function hideEditDesignPanel() {
    const panel = document.getElementById('edit-panel-designs');
    if (panel) panel.style.display = 'none';
    editingDesignId = null;
}

function buildDesignEditBody() {
    const newId = document.getElementById('edit-design-id').value.trim();
    const newName = document.getElementById('edit-design-name').value.trim();
    const nsBox = document.getElementById('edit-design-no-spinnaker');
    const odBox = document.getElementById('edit-design-one-design');
    const body = {designId: editingDesignId, newId, canonicalName: newName};
    if (nsBox) body.noSpinnaker = !!nsBox.checked;
    if (odBox) body.oneDesign = !!odBox.checked;
    const yearInput = document.getElementById('edit-design-year');
    if (yearInput) body.designYear = yearInput.value.trim();
    body.links = textToLinks(document.getElementById('edit-design-links').value);
    return body;
}

async function saveDesignEdit() {
    if (!isWriteAllowed() || !editingDesignId) return;
    const statusEl = document.getElementById('edit-status-designs');
    statusEl.textContent = 'Saving…';
    const result = await fetchJson('/api/designs/edit', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(buildDesignEditBody())
    });
    if (!result || !result.ok) {
        statusEl.textContent = 'Save failed: ' + ((result && result.error) || 'see console');
        return;
    }
    let msg = result.noop ? 'No change.' : 'Saved.';
    if (result.idChanged)   msg += ' ID → ' + result.newDesignId + '.';
    if (result.nameChanged) msg += ' Name updated.';
    if (result.yearChanged) msg += ' Design year updated (the profile updates on the next PF run).';
    if (result.linksChanged) msg += ' Links updated.';
    if (result.updatedBoats > 0)
        msg += ' ' + result.updatedBoats + ' boat' + (result.updatedBoats !== 1 ? 's' : '') + ' re-keyed.';
    if (result.updatedRaces > 0)
        msg += ' ' + result.updatedRaces + ' race(s).';
    statusEl.textContent = msg;
    clearSelection('designs');
    loadList('designs', 0);
}

async function requestDesignEdit() {
    if (!editingDesignId) return;
    const statusEl = document.getElementById('edit-status-designs');
    const email = document.getElementById('edit-email-designs')?.value.trim() || '';
    const message = document.getElementById('edit-message-designs')?.value.trim() || '';
    const body = buildDesignEditBody();
    if (email) body.email = email;
    if (message) body.message = message;
    statusEl.textContent = 'Submitting request…';
    const result = await fetchJson('/api/designs/edit-request', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body)
    });
    if (result && result.ok) {
        statusEl.textContent = 'Request recorded.';
        clearSelection('designs');
    } else {
        statusEl.textContent = 'Failed to record request — see console.';
    }
}

// ---- Edit club ----

let editingClubId = null;

function showEditClubPanel() {
    const ids = Array.from(state.selected.clubs);
    if (ids.length !== 1) return;
    const item = state.selectedData.clubs.get(ids[0]);
    if (!item) return;
    editingClubId = item.id;
    const title = document.getElementById('edit-panel-title-clubs');
    title.textContent = isWriteAllowed()
        ? ('Edit Club ' + item.id)
        : ('Request edit for Club ' + item.id);
    document.getElementById('edit-club-short-name').value = item.shortName || '';
    document.getElementById('edit-club-long-name').value = item.longName || '';
    document.getElementById('edit-club-state').value = item.state || '';
    document.getElementById('edit-club-email').value = item.email || '';
    renderClubTopyachtGroups(Array.isArray(item.topyachtGroups) ? item.topyachtGroups : []);
    renderClubSailsysEvents(Array.isArray(item.sailsysEvents) ? item.sailsysEvents : []);
    document.getElementById('edit-status-clubs').textContent = '';
    document.getElementById('edit-panel-clubs').style.display = '';
    const w = isWriteAllowed();
    document.getElementById('edit-club-save-btn').style.display = w ? '' : 'none';
    document.getElementById('edit-club-request-btn').style.display = w ? 'none' : '';
    document.getElementById('edit-club-email-row').style.display = w ? 'none' : '';
    document.getElementById('edit-club-message-row').style.display = w ? 'none' : '';
    if (!w) document.getElementById('edit-request-email-clubs').value = requestEmail;
}

function hideEditClubPanel() {
    const panel = document.getElementById('edit-panel-clubs');
    if (panel) panel.style.display = 'none';
    editingClubId = null;
}

// ---- Edit series (type) ----

const SERIES_TYPE_LABELS = {spin: 'Spin', ns: 'NS', '2h': '2H', mixed: 'Mixed', unknown: 'Unknown'};
let editingSeriesIds = [];

function showEditSeriesPanel() {
    const items = Array.from(state.selected.series)
        .map(id => state.selectedData.series.get(id)).filter(Boolean);
    if (items.length === 0) return;
    editingSeriesIds = items.map(it => it.id);
    const w = isWriteAllowed();
    const what = items.length === 1 ? ('Series ' + items[0].name) : (items.length + ' series');
    document.getElementById('edit-panel-title-series').textContent =
        (w ? 'Edit ' : 'Request edit for ') + what;
    // Pre-select the common type when all selected series agree.
    const types = new Set(items.map(it => it.seriesType || 'unknown'));
    document.getElementById('edit-series-type').value = types.size === 1 ? [...types][0] : 'unknown';
    document.getElementById('edit-status-series').textContent = '';
    document.getElementById('edit-series-save-btn').style.display = w ? '' : 'none';
    document.getElementById('edit-series-request-btn').style.display = w ? 'none' : '';
    document.getElementById('edit-series-email-row').style.display = w ? 'none' : '';
    document.getElementById('edit-series-message-row').style.display = w ? 'none' : '';
    if (!w) document.getElementById('edit-request-email-series').value = requestEmail;
    document.getElementById('edit-panel-series').style.display = '';
}

function hideEditSeriesPanel() {
    const panel = document.getElementById('edit-panel-series');
    if (panel) panel.style.display = 'none';
    editingSeriesIds = [];
}

function buildSeriesEditBody() {
    return {
        seriesIds: editingSeriesIds,
        seriesType: document.getElementById('edit-series-type').value
    };
}

async function saveSeriesEdit() {
    if (!isWriteAllowed() || editingSeriesIds.length === 0) return;
    const statusEl = document.getElementById('edit-status-series');
    statusEl.textContent = 'Saving…';
    const result = await fetchJson('/api/series/edit', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(buildSeriesEditBody())
    });
    if (!result || !result.ok) {
        statusEl.textContent = 'Save failed: ' + ((result && result.error) || 'see console');
        return;
    }
    statusEl.textContent = `Saved — ${result.racesChanged} race(s) affected; the analysis applies it on its next run.`;
    clearSelection('series');
    loadList('series', 0);
}

async function requestSeriesEdit() {
    if (editingSeriesIds.length === 0) return;
    const statusEl = document.getElementById('edit-status-series');
    const email = document.getElementById('edit-request-email-series')?.value.trim() || '';
    const message = document.getElementById('edit-series-message')?.value.trim() || '';
    const body = buildSeriesEditBody();
    if (email) body.email_from = email;
    if (message) body.message = message;
    statusEl.textContent = 'Submitting request…';
    const result = await fetchJson('/api/series/edit-request', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(body)
    });
    if (result && result.ok) {
        statusEl.textContent = 'Request recorded.';
        clearSelection('series');
    } else {
        statusEl.textContent = 'Failed to record request — see console.';
    }
}

// ---- Per-club import (TopYacht today; more importers as they become club-scoped) ----

let clubImportPoller = null;

function showImportClubPanel() {
    const ids = Array.from(state.selected.clubs);
    if (ids.length === 0 || !isWriteAllowed()) return;
    const list = document.getElementById('import-list-clubs');
    list.innerHTML = 'Import races for ' + ids.length + ' club' + (ids.length !== 1 ? 's' : '') + ':<ul>'
        + ids.map(id => {
            const item = state.selectedData.clubs.get(id) || {};
            const groups = Array.isArray(item.topyachtGroups) ? item.topyachtGroups : [];
            const sailsys = Array.isArray(item.sailsysEvents) ? item.sailsysEvents : [];
            const parts = [];
            if (groups.length) {
                const urlCount = groups.reduce((n, g) => n + (g.urls || []).length, 0);
                parts.push('TopYacht: ' + groups.map(g => g.name || g.prefix).join(', ')
                    + ' (' + urlCount + ' URL' + (urlCount !== 1 ? 's' : '') + ')');
            }
            if (sailsys.length) {
                parts.push('SailSys: ' + sailsys.map(e =>
                    e.name || (e.clubId != null ? 'club ' + e.clubId : 'series ' + e.seriesId))
                    .join(', '));
            }
            const note = parts.length
                ? esc(parts.join(' · '))
                : '<span style="color:#a00;">nothing configured to import</span>';
            return '<li>' + esc(id) + ' — ' + esc(item.shortName || item.longName || '') + ' (' + note + ')</li>';
        }).join('')
        + '</ul>';
    document.getElementById('import-status-clubs').textContent = '';
    document.getElementById('import-result-clubs').innerHTML = '';
    document.getElementById('import-run-btn-clubs').disabled = false;
    document.getElementById('import-panel-clubs').style.display = '';
}

function hideImportClubPanel() {
    const panel = document.getElementById('import-panel-clubs');
    if (panel) panel.style.display = 'none';
    if (clubImportPoller) {
        clearInterval(clubImportPoller);
        clubImportPoller = null;
    }
}

async function performClubImport() {
    const ids = Array.from(state.selected.clubs);
    if (ids.length === 0 || !isWriteAllowed()) return;
    const statusEl = document.getElementById('import-status-clubs');
    const runBtn = document.getElementById('import-run-btn-clubs');
    runBtn.disabled = true;
    statusEl.textContent = 'Starting import…';
    document.getElementById('import-result-clubs').innerHTML = '';
    const run = await fetchJson('/api/clubs/import', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({ids})
    });
    if (!run || !run.runId) {
        statusEl.textContent = 'Import failed to start: ' + ((run && run.error) || 'see console');
        runBtn.disabled = false;
        return;
    }
    renderClubImportRun(run);
    if (clubImportPoller) clearInterval(clubImportPoller);
    clubImportPoller = setInterval(async () => {
        const latest = await fetchJson('/api/clubs/import/' + encodeURIComponent(run.runId));
        if (!latest) return;
        renderClubImportRun(latest);
        if (!latest.running) {
            clearInterval(clubImportPoller);
            clubImportPoller = null;
            runBtn.disabled = false;
            // Refresh the club rows so the race counts reflect what was just imported.
            loadList('clubs', 0);
        }
    }, 2000);
}

const CLUB_IMPORT_COUNT_LABELS = {
    'topyacht.clubs': 'TopYacht: clubs visited',
    'topyacht.series': 'TopYacht: series pages',
    'topyacht.racesImported': 'TopYacht: races imported',
    'topyacht.racesAlreadyPresent': 'TopYacht: races already present',
    'topyacht.finishers': 'TopYacht: finishers imported'
};

// Labels for the phases a club import passes through. The analysis phases matter to the
// user: an import strips derived data from every race and boat it touched, so the site
// looks broken until they finish.
const CLUB_IMPORT_PHASES = {
    'importing': 'Fetching results',
    'build-indexes': 'Rebuilding indexes',
    'analysis': 'Analysing certificates',
    'reference-factors': 'Computing reference factors',
    'pf-optimise': 'Running the PF optimiser'
};

function renderClubImportRun(run) {
    const statusEl = document.getElementById('import-status-clubs');
    if (run.running) {
        const phase = CLUB_IMPORT_PHASES[run.phase] || run.phase || 'Working';
        statusEl.textContent = phase + '… (don\u2019t reload until this finishes)';
    } else if (run.state === 'failed') {
        statusEl.textContent = 'Import failed: ' + (run.error || 'see log');
    } else {
        statusEl.textContent = 'Import complete.';
    }
    // width:auto keeps the value column beside its label instead of letting the table
    // stretch to the panel and strand the numbers at the far right.
    const counts = run.counts || {};
    const rows = Object.keys(counts).map(k =>
        '<tr><td style="padding:1px 0.6rem 1px 0;white-space:nowrap;">'
        + esc(CLUB_IMPORT_COUNT_LABELS[k] || k)
        + '</td><td style="padding:1px 0;text-align:right;font-variant-numeric:tabular-nums;">'
        + esc(counts[k]) + '</td></tr>').join('');
    let html = rows ? '<table style="width:auto;">' + rows + '</table>' : '';
    if (!run.running) {
        html += '<div style="margin-top:0.4rem;">'
            + esc(run.warnings) + ' warning' + (run.warnings !== 1 ? 's' : '') + ', '
            + esc(run.errors) + ' error' + (run.errors !== 1 ? 's' : '')
            + ' &nbsp; <a href="' + esc(run.logUrl) + '" download>Download log</a></div>';
    }
    document.getElementById('import-result-clubs').innerHTML = html;
}

async function copyClubEmails() {
    const selected = [...state.selected.clubs];
    let url;
    if (selected.length > 0) {
        url = `/api/clubs/emails?ids=${encodeURIComponent(selected.join(','))}`;
    } else {
        const q = document.getElementById('q-clubs').value;
        url = `/api/clubs/emails?q=${encodeURIComponent(q)}`;
        const showExcludedEl = document.getElementById('show-excluded-clubs');
        if (showExcludedEl?.checked) url += '&showExcluded=true';
        const hideEmptyEl = document.getElementById('hide-empty-clubs');
        if (hideEmptyEl?.checked) url += '&hideEmpty=true';
    }
    const data = await fetchJson(url);
    if (!data || !data.emails) return;
    const btn = document.getElementById('copy-emails-btn');
    if (!data.emails.length) {
        btn.textContent = 'No emails';
        setTimeout(() => btn.textContent = 'Copy emails', 2000);
        return;
    }
    const text = data.emails.join(', ');
    try {
        await navigator.clipboard.writeText(text);
        const orig = btn.textContent;
        btn.textContent = `Copied ${data.emails.length}`;
        setTimeout(() => btn.textContent = orig, 2000);
    } catch (e) {
        console.error('Clipboard write failed:', e);
        window.prompt(`Copy ${data.emails.length} emails (Ctrl+A, Ctrl+C):`, text);
    }
}

// ---- TopYacht event editor (prefix / name / URLs per event) ----

// Renders one editable row per event group. Rows are plain DOM rather than a re-rendered
// template so typing in one field never disturbs the others; readClubTopyachtGroups()
// scrapes the current values back out at save time.
// Only what is actually configured is rendered — a club with no TopYacht events shows
// none, and an empty row is added deliberately with the + button. Seeding a blank row
// made every club look half-configured and invited an accidental empty save.
function renderClubTopyachtGroups(groups) {
    const host = document.getElementById('edit-club-topyacht-groups');
    if (!host) return;
    host.innerHTML = '';
    groups.forEach(g => host.appendChild(buildClubTopyachtRow(g)));
}

function buildClubTopyachtRow(group) {
    group = group || {};
    const row = document.createElement('div');
    row.className = 'topyacht-group-row';
    row.style.cssText = 'display:grid;grid-template-columns:1fr 2fr auto;gap:0.4rem;'
        + 'align-items:start;margin-bottom:0.5rem;padding:0.5rem;border:1px solid #ddd;'
        + 'border-radius:4px;background:#fff;';

    const prefix = document.createElement('input');
    prefix.type = 'text';
    prefix.className = 'ty-prefix';
    prefix.placeholder = 'prefix (e.g. mirw)';
    prefix.title = 'Stable short ID for this event — becomes part of every series and race ID';
    prefix.value = group.prefix || '';
    prefix.style.cssText = 'padding:3px 6px;font-family:monospace;';

    const name = document.createElement('input');
    name.type = 'text';
    name.className = 'ty-name';
    name.placeholder = 'long name (optional, e.g. Magnetic Island Race Week)';
    name.value = group.name || '';
    name.style.cssText = 'padding:3px 6px;';

    const remove = document.createElement('button');
    remove.type = 'button';
    remove.textContent = '✕';
    remove.title = 'Remove this event';
    remove.onclick = () => row.remove();

    // Regattas publish each division as its own TopYacht series; ticking this collapses
    // them into one series whose races carry a division per contributing series. Wrong for
    // a club's own season, where Saturday/Twilight/Passage really are separate series.
    const mergeLabel = document.createElement('label');
    mergeLabel.style.cssText = 'grid-column:1 / -1;font-size:0.85rem;color:#555;';
    mergeLabel.title = 'Tick for a regatta whose series are divisions of one event '
        + '(Spinnaker Div 1, Div 2, Non-Spinnaker...). Leave clear for a club season.';
    const merge = document.createElement('input');
    merge.type = 'checkbox';
    merge.className = 'ty-merge';
    merge.checked = !!group.mergeDivisions;
    mergeLabel.append(merge, document.createTextNode(' Series are divisions of one event'));

    const urls = document.createElement('textarea');
    urls.className = 'ty-urls';
    urls.rows = Math.max(2, (group.urls || []).length);
    urls.placeholder = 'One index URL per line (usually one per season)';
    urls.value = (group.urls || []).join('\n');
    urls.style.cssText = 'grid-column:1 / -1;font-family:monospace;font-size:0.85rem;'
        + 'padding:3px 6px;width:100%;';

    row.append(prefix, name, remove, mergeLabel, urls);
    return row;
}

function addClubTopyachtGroup() {
    const host = document.getElementById('edit-club-topyacht-groups');
    if (host) host.appendChild(buildClubTopyachtRow());
}

function readClubTopyachtGroups() {
    const host = document.getElementById('edit-club-topyacht-groups');
    if (!host) return [];
    return Array.from(host.querySelectorAll('.topyacht-group-row')).map(row => ({
        prefix: row.querySelector('.ty-prefix').value.trim(),
        name: row.querySelector('.ty-name').value.trim(),
        mergeDivisions: row.querySelector('.ty-merge').checked,
        urls: row.querySelector('.ty-urls').value.split(/\r?\n/)
            .map(s => s.trim()).filter(s => s.length > 0)
    })).filter(g => g.urls.length > 0);
}

// ---- SailSys event editor (one row per opted-in club or series) ----

function renderClubSailsysEvents(events) {
    const host = document.getElementById('edit-club-sailsys-events');
    if (!host) return;
    host.innerHTML = '';
    events.forEach(e => host.appendChild(
        buildClubSailsysRow(e.clubId != null ? 'club' : 'series', e)));
}

// `kind` is passed rather than inferred from the event: a row being added has no ID yet,
// so inferring from a null clubId would classify every new club row as a series.
function buildClubSailsysRow(kind, event) {
    event = event || {};
    const row = document.createElement('div');
    row.className = 'sailsys-event-row';
    row.dataset.kind = kind;
    row.style.cssText = 'display:grid;grid-template-columns:auto auto 2fr auto;gap:0.4rem;'
        + 'align-items:center;margin-bottom:0.4rem;padding:0.4rem 0.5rem;border:1px solid #ddd;'
        + 'border-radius:4px;background:#fff;';

    const label = document.createElement('span');
    label.textContent = kind === 'club' ? 'SailSys club' : 'SailSys series';
    label.style.cssText = 'font-size:0.85rem;color:#555;white-space:nowrap;';
    label.title = kind === 'club'
        ? 'Imports whatever series this SailSys club currently lists. New seasons appear '
          + 'automatically; past seasons need their own series entry.'
        : 'Imports this one SailSys series, including a past season.';

    const id = document.createElement('input');
    id.type = 'number';
    id.min = '1';
    id.className = 'ss-id';
    id.placeholder = kind === 'club' ? 'club ID' : 'series ID';
    id.value = (kind === 'club' ? event.clubId : event.seriesId) ?? '';
    id.style.cssText = 'padding:3px 6px;width:8em;font-family:monospace;';

    const name = document.createElement('input');
    name.type = 'text';
    name.className = 'ss-name';
    name.placeholder = 'label (optional)';
    name.value = event.name || '';
    name.style.cssText = 'padding:3px 6px;';

    const remove = document.createElement('button');
    remove.type = 'button';
    remove.textContent = '✕';
    remove.title = 'Remove this SailSys event';
    remove.onclick = () => row.remove();

    row.append(label, id, name, remove);
    return row;
}

function addClubSailsysEvent(kind) {
    const host = document.getElementById('edit-club-sailsys-events');
    if (!host) return;
    host.appendChild(buildClubSailsysRow(kind));
}

function readClubSailsysEvents() {
    const host = document.getElementById('edit-club-sailsys-events');
    if (!host) return [];
    return Array.from(host.querySelectorAll('.sailsys-event-row')).map(row => {
        const value = parseInt(row.querySelector('.ss-id').value, 10);
        if (!Number.isFinite(value) || value <= 0) return null;
        const name = row.querySelector('.ss-name').value.trim();
        return row.dataset.kind === 'club'
            ? {clubId: value, name}
            : {seriesId: value, name};
    }).filter(e => e !== null);
}

function buildClubEditBody() {
    return {
        clubId: editingClubId,
        shortName: document.getElementById('edit-club-short-name').value.trim(),
        longName: document.getElementById('edit-club-long-name').value.trim(),
        state: document.getElementById('edit-club-state').value.trim(),
        email: document.getElementById('edit-club-email').value.trim(),
        topyachtGroups: readClubTopyachtGroups(),
        sailsysEvents: readClubSailsysEvents()
    };
}

async function saveClubEdit() {
    if (!isWriteAllowed() || !editingClubId) return;
    const statusEl = document.getElementById('edit-status-clubs');
    statusEl.textContent = 'Saving…';
    const result = await fetchJson('/api/clubs/edit', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(buildClubEditBody())
    });
    if (!result || !result.ok) {
        statusEl.textContent = 'Save failed: ' + ((result && result.error) || 'see console');
        return;
    }
    statusEl.textContent = result.noop ? 'No change.' : 'Saved.';
    clearSelection('clubs');
    loadList('clubs', 0);
}

async function requestClubEdit() {
    if (!editingClubId) return;
    const statusEl = document.getElementById('edit-status-clubs');
    const email = document.getElementById('edit-request-email-clubs')?.value.trim() || '';
    const message = document.getElementById('edit-club-message')?.value.trim() || '';
    const body = buildClubEditBody();
    if (email) body.email_from = email;
    if (message) body.message = message;
    statusEl.textContent = 'Submitting request…';
    const result = await fetchJson('/api/clubs/edit-request', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(body)
    });
    if (result && result.ok) {
        statusEl.textContent = 'Request recorded.';
        clearSelection('clubs');
    } else {
        statusEl.textContent = 'Failed to record request — see console.';
    }
}

// ---- Race division chart ----

function setupRaceDivisionChart(raceId, raceJson) {
    currentDivRaceId = raceId;
    updateRaceNav();

    const rawDivisions = (raceJson.divisions || []);
    if (rawDivisions.length === 0) {
        document.getElementById('division-section-races').style.display = 'none';
        return;
    }
    // Map null/blank division names to "" (sentinel for API) and display as "Results".
    // Deduplicate by value so multiple null-named divisions collapse to one "" option.
    const fallbackLabel = 'Results';
    const seen = new Set();
    const divisions = [];
    for (const d of rawDivisions) {
        const value = (d.name != null && d.name !== '') ? d.name : '';
        if (seen.has(value)) continue;
        seen.add(value);
        divisions.push({ value, label: value !== '' ? value : fallbackLabel });
    }
    // Add an "All" option (sentinel "__all__") when there's more than one division.
    if (divisions.length > 1) divisions.push({value: '__all__', label: 'All'});
    const select = document.getElementById('race-division-select');
    select.innerHTML = '';
    divisions.forEach(({ value, label }) => {
        const opt = document.createElement('option');
        opt.value = value;
        opt.textContent = label;
        select.appendChild(opt);
    });

    const parts = [];
    if (raceJson.clubId)     parts.push(raceJson.clubId);
    if (raceJson.date)       parts.push(raceJson.date);
    if (raceJson.name)       parts.push(raceJson.name);
    document.getElementById('race-div-title').textContent = parts.join(' — ');

    const raceItem = state.currentRaceIdx >= 0 ? state.raceItems[state.currentRaceIdx] : null;
    const seriesName = raceItem?.seriesName || '';
    const raceName   = raceJson.name || '';
    const labelParts = [];
    if (seriesName) labelParts.push(seriesName);
    if (raceName)   labelParts.push(raceName);
    document.getElementById('race-series-race-label').textContent = labelParts.join(' — ');

    // Keep the division chosen on the previous race (prev/next navigation); otherwise show
    // All for a multi-division race.
    const preferred = preferredDivision && divisions.some(d => d.value === preferredDivision)
        ? preferredDivision
        : divisions.length > 1 ? '__all__' : divisions[0].value;
    preferredDivision = null;
    select.value = preferred;
    loadRaceDivChart(raceId, preferred);
    loadRaceHandicapCalc(raceId, preferred);
}

function updateRaceNav() {
    document.getElementById('race-prev-btn').disabled = state.currentRaceIdx <= 0;
    document.getElementById('race-next-btn').disabled =
        state.currentRaceIdx < 0 || state.currentRaceIdx >= state.raceItems.length - 1;
}

function prevRace() {
    if (state.currentRaceIdx > 0) {
        preferredDivision = document.getElementById('race-division-select').value || null;
        state.currentRaceIdx--;
        const r = state.raceItems[state.currentRaceIdx];
        if (state.selected.races.size <= 1) selectOnly('races', r);
        loadDetail('races', r.id, r);
    }
}

function nextRace() {
    if (state.currentRaceIdx < state.raceItems.length - 1) {
        preferredDivision = document.getElementById('race-division-select').value || null;
        state.currentRaceIdx++;
        const r = state.raceItems[state.currentRaceIdx];
        if (state.selected.races.size <= 1) selectOnly('races', r);
        loadDetail('races', r.id, r);
    }
}

/**
 * Shows the Prev / Next bar under the table (boats and designs pages) for the row whose
 * detail is open, labelled with its name and position in the loaded rows.
 */
function updateEntityNav(entity, id) {
    const items = state.navItems[entity];
    // Opened other than by a row click (e.g. a share link): find the row by id
    if (!items[state.navIdx[entity]] || items[state.navIdx[entity]].id !== id)
        state.navIdx[entity] = items.findIndex(it => it.id === id);
    const idx = state.navIdx[entity];
    const nav = document.getElementById('nav-' + entity);
    if (!nav) return;
    nav.style.display = '';
    document.getElementById('nav-prev-' + entity).disabled = idx <= 0;
    document.getElementById('nav-next-' + entity).disabled = idx < 0 || idx >= items.length - 1;
    if (idx >= 0 && idx < items.length) {
        const item = items[idx];
        const name = entity === 'designs' ? (item.canonicalName || item.id) + (item.flags || '') : (item.name || item.id);
        document.getElementById('nav-label-' + entity).textContent = `${name}  (${idx + 1} / ${items.length})`;
    }
}

/** Opens the detail of the previous (step −1) or next (+1) loaded row. */
function stepEntity(entity, step) {
    const idx = state.navIdx[entity] + step;
    if (idx < 0 || idx >= state.navItems[entity].length) return;
    state.navIdx[entity] = idx;
    const item = state.navItems[entity][idx];
    if (state.selected[entity].size <= 1) selectOnly(entity, item);
    loadDetail(entity, item.id, item);
}

function onRaceDivisionChange() {
    if (!currentDivRaceId) return;
    const divName = document.getElementById('race-division-select').value;
    loadRaceDivChart(currentDivRaceId, divName);
    applyRaceCalcDivision(divName);
}

function onRaceElapsedChange() {
    showRaceElapsed = document.getElementById('race-show-elapsed').checked;
    sessionStorage.setItem(RACE_ELAPSED_KEY, String(showRaceElapsed));
    onRaceDivisionChange();
}

function onRaceErrorBarsChange() {
    showRaceErrorBars = document.getElementById('race-show-error-bars').checked;
    sessionStorage.setItem(RACE_ERR_KEY, String(showRaceErrorBars));
    onRaceDivisionChange();
}

function onRaceTrendChange() {
    showRaceTrendLine = document.getElementById('race-show-trend').checked;
    sessionStorage.setItem(RACE_TREND_KEY, String(showRaceTrendLine));
    onRaceDivisionChange();
}

function onDivXFactorChange(sel) {
    divXFactor = sel.value;
    sessionStorage.setItem(DIV_XFACTOR_KEY, divXFactor);
    DIV_XFACTOR_SELECT_IDS.forEach(id => {
        const other = document.getElementById(id);
        if (other && other !== sel
            && [...other.options].some(o => o.value === divXFactor))
            other.value = divXFactor;
    });
    if (lastRaceDivData) renderDivisionChart(lastRaceDivData);
    if (seriesChartData && seriesCurrentDivision != null)
        renderSeriesChartForDivision(seriesCurrentDivision, {refreshCalc: false});
}

function onSeriesTrendChange(cb) {
    showSeriesTrend = cb.checked;
    sessionStorage.setItem(SERIES_TREND_KEY, String(showSeriesTrend));
    onSeriesDivisionChange();
}

function onSeriesElapsedChange() {
    showSeriesElapsed = document.getElementById('series-show-elapsed').checked;
    sessionStorage.setItem(SERIES_ELAPSED_KEY, String(showSeriesElapsed));
    if (seriesChartData) renderSeriesChartForDivision(seriesCurrentDivision, {refreshCalc: false});
}

function onShowLegendChange(cb) {
    showLegend = cb.checked;
    sessionStorage.setItem(SHOW_LEGEND_KEY, String(showLegend));
    ['race-show-legend', 'series-show-legend'].forEach(id => {
        const el = document.getElementById(id);
        if (el && el !== cb) el.checked = showLegend;
    });
    const update = legendLayoutSettings();
    ['race-division-chart', 'series-chart'].forEach(id => {
        const div = document.getElementById(id);
        if (div && div.data) Plotly.relayout(id, update);
    });
}

// Thickens a trend line when hovered and restores it on unhover (trend traces opt in
// by setting meta.trendLine = true with baseWidth + hoverWidth values), and shows the
// performance-profile pentagon popup when hovering a boat point (any trace whose
// customdata carries a boatId), matching the boat-name hover in the handicap calculator.
function attachTrendHoverHandlers(chartId) {
    const div = document.getElementById(chartId);
    if (!div || !div.on) return;
    div.removeAllListeners && div.removeAllListeners('plotly_hover');
    div.removeAllListeners && div.removeAllListeners('plotly_unhover');
    div.on('plotly_hover', ev => {
        const pt = ev.points && ev.points[0];
        if (!pt) return;
        const trace = div.data && div.data[pt.curveNumber];
        if (trace && trace.meta && trace.meta.trendLine) {
            Plotly.restyle(chartId, {'line.width': trace.meta.hoverWidth}, [pt.curveNumber]);
            return;
        }
        const boatId = pt.customdata && pt.customdata.boatId;
        if (!boatId || !window.HandicapCalc || !window.HandicapCalc.showPentagonPopupAt) return;
        const me = ev.event;
        const x = me && me.clientX != null ? me.clientX : 0;
        const y = me && me.clientY != null ? me.clientY : 0;
        const color = (trace && trace.line && trace.line.color)
            || (trace && trace.marker && trace.marker.color)
            || '#1f77b4';
        // pt.text is the per-point string Plotly populates from trace.text; we use
        // it as the immediate popup content since the trace has hoverinfo:'none'
        // (so Plotly renders no native bubble).
        const text = (typeof pt.text === 'string' && pt.text)
            || (Array.isArray(trace && trace.text) ? trace.text[pt.pointIndex] : null);
        window.HandicapCalc.showPentagonPopupAt(x, y, boatId, color, text);
    });
    div.on('plotly_unhover', ev => {
        const pt = ev.points && ev.points[0];
        if (!pt) return;
        const trace = div.data && div.data[pt.curveNumber];
        if (trace && trace.meta && trace.meta.trendLine) {
            Plotly.restyle(chartId, {'line.width': trace.meta.baseWidth}, [pt.curveNumber]);
            return;
        }
        if (pt.customdata && pt.customdata.boatId
            && window.HandicapCalc && window.HandicapCalc.hidePentagonPopup) {
            window.HandicapCalc.hidePentagonPopup();
        }
    });
}

// Returns layout fragments controlling the legend. When shown, the legend is overlaid
// at the top-left of the plot area so toggling it does not change the plot area's height.
function legendLayoutSettings() {
    if (showLegend) {
        return {
            showlegend: true,
            legend: {
                x: 0.01, y: 0.99,
                xanchor: 'left', yanchor: 'top',
                bgcolor: 'rgba(255,255,255,0.85)',
                bordercolor: '#ccc',
                borderwidth: 1
            }
        };
    }
    return {showlegend: false};
}

async function loadRaceDivChart(raceId, divisionName) {
    if (!raceId || divisionName == null) return;
    const params = new URLSearchParams({ raceId, divisionName });
    const data = await fetchJson('/api/comparison/division?' + params);
    if (!data || !data.finishers || data.finishers.length === 0) {
        document.getElementById('division-section-races').style.display = 'none';
        Plotly.purge('race-division-chart');
        return;
    }
    const VARIANT_LABELS = { spin: 'Spin', nonSpin: 'Non-Spin', twoHanded: 'Two-Handed', mixed: 'MIXED' };
    const labelEl = document.getElementById('race-variant-label');
    if (labelEl) {
        labelEl.textContent = 'Variant: ' + (VARIANT_LABELS[data.divisionVariant] ?? data.divisionVariant ?? '');
        // Entries analysed as another variant than they were entered (the series type,
        // division name or design overrides their own flag)
        const overridden = data.finishers.filter(f => f.enteredVariant);
        if (overridden.length > 0) {
            labelEl.textContent += ` (${overridden.length} of ${data.finishers.length} entered as `
                + [...new Set(overridden.map(f => VARIANT_LABELS[f.enteredVariant] || f.enteredVariant))].join('/') + ')';
            labelEl.title = 'Entered as another variant, overridden by the series type, division name or design: '
                + overridden.map(f => f.name).join(', ');
        }
    }

    // Show note about excluded finishers
    const plotted = data.finishers.filter(f => f.pf != null && f.elapsed > 0).length;
    const noteEl = document.getElementById('race-division-note');
    if (noteEl) {
        const total = data.totalFinishers ?? data.finishers.length;
        if (plotted < total) {
            const apiExcluded = total - data.finishers.length;
            const noPf = data.finishers.length - plotted;
            let parts = [];
            if (apiExcluded > 0) parts.push(apiExcluded + ' no data');
            if (noPf > 0) parts.push(noPf + ' no PF');
            noteEl.textContent = 'Showing ' + plotted + ' of ' + total + ' finishers (' + parts.join(', ') + ')';
        } else {
            noteEl.textContent = '';
        }
    }

    // Copies of this race imported elsewhere (another series, club or source): each boat's
    // result counts once, in the copy where its division is largest.
    const dupEl = document.getElementById('race-duplicate-note');
    if (dupEl) {
        const copies = data.sameRaceAs || [];
        const elsewhere = data.finishers.filter(f => f.countedIn).length;
        dupEl.innerHTML = copies.length === 0 ? '' :
            'Same race as ' + copies.map(c =>
                `<a href="races.html?${new URLSearchParams({id: c.raceId})}">${esc(c.raceId)}</a>`).join(', ')
            + (elsewhere > 0 ? ` — ${elsewhere} of these results count there, not here` : '')
            + ` ${infoBtn('race-duplicates', 'The same race imported more than once. Each boat\'s result counts once in its PF, in the copy where its division is largest; here it only helps set the reference time.')}`;
    }

    renderDivisionChart(data);
}

function renderDivisionChart(data) {
    lastRaceDivData = data;
    const allFinishers = (data.finishers || []).filter(f => f.pf != null && f.elapsed > 0);
    if (allFinishers.length === 0) return;

    // Allocated handicaps from the race-tab calculator. One calculator covers all race
    // boats, so each set's value map is global across divisions. Visibility flags
    // (PF/RF/per-set Allocated) come from the calc's table-header tickboxes.
    const allocSets = raceCalc().getAllSets();   // [{name, color, focused, show, values}]
    const focusedAllocValues = (allocSets.find(s => s.focused) || allocSets[0] || {values: new Map()}).values;
    const showPfLine = raceCalc().getShowPf();
    const showRfLine = raceCalc().getShowRf();

    // Group by division. Backend includes a "division" field on each finisher when
    // called with __all__; for a single-division request all finishers share the
    // same key and we end up with one group.
    const groups = new Map();
    allFinishers.forEach(f => {
        const k = f.division || '';
        if (!groups.has(k)) groups.set(k, []);
        groups.get(k).push(f);
    });
    const groupEntries = [...groups.entries()];
    const isMulti = groupEntries.length > 1;

    // X-factor selector options reflect data across all groups.
    const anyRf = allFinishers.some(f => f.rf != null && f.rfCorrected != null);
    const anyBcf = allFinishers.some(f => f.bcf != null);
    const anyAlloc = allocSets.some(s => allFinishers.some(f => s.values.has(f.boatId)));
    const xSelect = document.getElementById('race-div-xfactor');
    if (xSelect) {
        const opts = ['---', 'PF',
            ...(anyRf ? ['RF'] : []),
            ...(anyBcf ? ['BCF'] : []),
            ...(anyAlloc ? ['Allocated'] : [])
        ];
        if (!opts.includes(divXFactor)) divXFactor = '---';
        if (xSelect.options.length !== opts.length ||
            [...xSelect.options].map(o => o.value).join() !== opts.join()) {
            xSelect.innerHTML = opts.map(o => `<option value="${o}">${o}</option>`).join('');
        }
        xSelect.value = divXFactor;
    }

    // Vertical error bars on corrected times: factor uncertainty propagates multiplicatively
    // to the corrected time — e.g. PF_upper_time = elapsed * pf_upper / 60
    function yErrArrays(rows, factorKey, weightKey) {
        const plus = rows.map(f => {
            if (!showRaceErrorBars || !f[weightKey] || !f[factorKey]) return 0;
            const b = errorBounds(f[factorKey], f[weightKey]);
            return b ? f.elapsed / 60 * (b.upper - f[factorKey]) : 0;
        });
        const minus = rows.map(f => {
            if (!showRaceErrorBars || !f[weightKey] || !f[factorKey]) return 0;
            const b = errorBounds(f[factorKey], f[weightKey]);
            return b ? f.elapsed / 60 * (f[factorKey] - b.lower) : 0;
        });
        return { type: 'data', array: plus, arrayminus: minus,
                 visible: showRaceErrorBars, thickness: 1.5, width: 4 };
    }

    function hoverTexts(label, times, labels) {
        return times.map((t, i) =>
            t != null ? `${esc(labels[i])}<br>${label}: ${fmtTime(t * 60)}` : '');
    }

    function buildTrendTrace(plotPts, name, color, opts) {
        const pts = plotPts.filter(p => p.x != null && p.y != null);
        if (pts.length < 2) return null;
        const n = pts.length;
        const sx = pts.reduce((s, p) => s + p.x, 0);
        const sy = pts.reduce((s, p) => s + p.y, 0);
        const sxx = pts.reduce((s, p) => s + p.x * p.x, 0);
        const sxy = pts.reduce((s, p) => s + p.x * p.y, 0);
        const denom = n * sxx - sx * sx;
        if (denom === 0) return null;
        const slope = (n * sxy - sx * sy) / denom;
        const intercept = (sy - slope * sx) / n;
        const xMin = Math.min(...pts.map(p => p.x));
        const xMax = Math.max(...pts.map(p => p.x));
        return trendLineTrace(slope, intercept, xMin, xMax, name, color, opts);
    }

    // Build all traces + annotations for one division group. With "All" selected,
    // a separate group per division keeps lines from joining across divisions and
    // gives each its own trend line; lighten shifts the colour palette to a paler
    // shade for later divisions so divisions of the same race share a hue.
    function buildGroupTraces(groupFinishers, lighten, divLabel) {
        const finishers = groupFinishers;
        const elapsedColor = lightenColor('#555', lighten);
        const pfColor = lightenColor('#2255aa', lighten);
        const rfColor = lightenColor('#c47900', lighten);
        const suffix = divLabel ? ` — ${divLabel}` : '';

        const rfFinishers = finishers
            .map(f => ({f, rf: f.rf, rfCorrMin: f.rfCorrected != null ? f.rfCorrected / 60 : null}))
            .filter(o => o.rf != null && o.rfCorrMin != null)
            .sort((a, b) => a.rf - b.rf);

        // Per-set allocated points (sorted by handicap) for this division group. Sets
        // hidden via the calc-header tickbox are dropped here so neither the trace nor
        // the trend line is built for them.
        const allocBundles = allocSets.filter(s => s.show !== false).map(s => ({
            ...s,
            color: lightenColor(s.color, lighten),
            pts: finishers
                .filter(f => s.values.has(f.boatId))
                .map(f => ({
                    f,
                    name: f.sailNumber ? `${f.sailNumber} ${f.name}` : f.name,
                    handicap: s.values.get(f.boatId),
                    correctedMin: f.elapsed * s.values.get(f.boatId) / 60
                }))
                .sort((a, b) => a.handicap - b.handicap)
        })).filter(b => b.pts.length > 0);

        const traces = [];
        let annotations = [];
        let xAxisTitle;

        if (divXFactor === '---') {
            // Natural mode: each line is plotted at its own factor's x, inverted (1/factor)
            // so the elapsed line is straight rather than hyperbolic. Elapsed sits at
            // x = 1/BCF = elapsed/T₀ — exactly linear in elapsed. PF / RF corrected and
            // Allocated land at 1/PF, 1/RF, 1/handicap respectively.
            const xs = finishers.map(f => f.pf != null && f.pf > 0 ? 1 / f.pf : null);
            const names = finishers.map(f => f.sailNumber ? `${f.sailNumber} ${f.name}` : f.name);
            const elapsed = finishers.map(f => f.elapsed / 60);
            const pfCorr = finishers.map(f => f.pfCorrected != null ? f.pfCorrected / 60 : null);

            const rfXs = rfFinishers.map(o => o.rf > 0 ? 1 / o.rf : null);
            const rfCorr = rfFinishers.map(o => o.rfCorrMin);
            const rfNames = rfFinishers.map(o => o.f.sailNumber ? `${o.f.sailNumber} ${o.f.name}` : o.f.name);
            const rfCustom = rfFinishers.map(o => ({boatId: o.f.boatId}));

            // Elapsed is plotted at 1/BCF for each finisher — drop finishers without a BCF.
            const elapsedRows = finishers
                .map((f, i) => ({f, x: f.bcf != null && f.bcf > 0 ? 1 / f.bcf : null, y: elapsed[i], name: names[i]}))
                .filter(r => r.x != null);
            const elapsedXs = elapsedRows.map(r => r.x);
            const elapsedYs = elapsedRows.map(r => r.y);
            const elapsedNames = elapsedRows.map(r => r.name);
            const elapsedCustom = elapsedRows.map(r => ({boatId: r.f.boatId}));

            const boatCustom = finishers.map(f => ({boatId: f.boatId}));

            if (showRaceElapsed && elapsedRows.length > 0) traces.push({
                x: elapsedXs, y: elapsedYs,
                mode: 'lines+markers', type: 'scatter', name: 'Elapsed' + suffix,
                legendgroup: 'elapsed' + suffix,
                line: {dash: 'dash', color: elapsedColor, width: 1.5}, marker: {size: 7},
                text: hoverTexts('Elapsed', elapsedYs, elapsedNames),
                hoverinfo: 'none', customdata: elapsedCustom
            });
            if (showPfLine) traces.push({
                x: xs, y: pfCorr, mode: 'lines+markers', type: 'scatter', name: 'PF corrected' + suffix,
                legendgroup: 'pf' + suffix,
                line: {dash: 'solid', color: pfColor, width: 2}, marker: {size: 7},
                error_y: yErrArrays(finishers, 'pf', 'rfWeight'),
                text: hoverTexts('PF corrected', pfCorr, names), hoverinfo: 'none', customdata: boatCustom
            });
            if (showRfLine && rfFinishers.length > 0) {
                traces.push({
                    x: rfXs, y: rfCorr, mode: 'lines+markers', type: 'scatter', name: 'RF corrected' + suffix,
                    legendgroup: 'rf' + suffix,
                    line: {dash: 'dot', color: rfColor, width: 1.5}, marker: {size: 7},
                    error_y: yErrArrays(rfFinishers.map(o => o.f), 'rf', 'rfWeight'),
                    text: hoverTexts('RF corrected', rfCorr, rfNames), hoverinfo: 'none', customdata: rfCustom
                });
            }

            if (showPfLine) addPodiumTraces(traces, finishers, xs, pfCorr, pfColor, 'none');

            allocBundles.forEach(b => {
                const allocXs = b.pts.map(p => p.handicap > 0 ? 1 / p.handicap : null);
                const allocYs = b.pts.map(p => p.correctedMin);
                const traceName = (allocBundles.length > 1
                    ? `${b.name} corrected` : 'Allocated handicap corrected') + suffix;
                traces.push({
                    x: allocXs, y: allocYs,
                    mode: 'lines+markers', type: 'scatter',
                    name: traceName,
                    legendgroup: `alloc:${b.name}` + suffix,
                    line: {dash: 'longdash', color: b.color, width: 2},
                    marker: {size: 8, symbol: 'square'},
                    text: b.pts.map(p =>
                        `${esc(p.name)}<br>${esc(b.name)}: ${p.handicap.toFixed(4)}`
                        + `<br>Corrected: ${fmtTime(p.correctedMin * 60)}`),
                    hoverinfo: 'none',
                    customdata: b.pts.map(p => ({boatId: p.f.boatId}))
                });
                if (b.focused) addAllocPodiumTraces(traces, b.pts, allocXs, allocYs, b.color, 'none');
            });

            if (showRaceTrendLine) {
                if (showRaceElapsed && elapsedRows.length > 0) {
                    const elapsedTrend = buildTrendTrace(
                        elapsedRows.map(r => ({x: r.x, y: r.y})), 'Elapsed trend' + suffix, elapsedColor);
                    if (elapsedTrend) traces.push(elapsedTrend);
                }
                if (showPfLine) {
                    const pfTrend = buildTrendTrace(
                        finishers.map((f, i) => ({x: xs[i], y: pfCorr[i]})), 'PF corr trend' + suffix, pfColor);
                    if (pfTrend) traces.push(pfTrend);
                }
                if (showRfLine && rfFinishers.length > 0) {
                    const rfTrend = buildTrendTrace(
                        rfFinishers.map((o, i) => ({x: rfXs[i], y: rfCorr[i]})),
                        'RF corr trend' + suffix, rfColor);
                    if (rfTrend) traces.push(rfTrend);
                }
                allocBundles.forEach(b => {
                    const traceName = (allocBundles.length > 1
                        ? `${b.name} corr trend` : 'Allocated corr trend') + suffix;
                    const allocTrend = buildTrendTrace(
                        b.pts.map(p => ({x: p.handicap > 0 ? 1 / p.handicap : null, y: p.correctedMin})),
                        traceName, b.color,
                        {baseWidth: 3.5, hoverWidth: 7});
                    if (allocTrend) traces.push(allocTrend);
                });
            }

            // Annotations are anchored at each boat's 1/PF (the PF-corrected x). Elapsed is
            // plotted at its 1/BCF x in natural mode, so it isn't co-located with the label
            // and is excluded from the y-positioning calculation.
            annotations = finishers.map((f, i) => {
                const ys = [];
                if (showPfLine && pfCorr[i] != null) ys.push(pfCorr[i]);
                return {
                    // Above the boat's top-most point on screen: the largest time, or the
                    // smallest when the y axis is inverted.
                    x: xs[i], y: ys.length > 0 ? (getDivChartInvert() ? Math.min(...ys) : Math.max(...ys)) : 0,
                    text: f.name, textangle: -90,
                    xanchor: 'center', yanchor: 'bottom', yshift: 6,
                    showarrow: false, cliponaxis: false, font: {size: 11}
                };
            });

            xAxisTitle = speedFactorAxisTitle(showRfLine && rfFinishers.length > 0 ? '1/PF, 1/RF' : '1/PF');

        } else {
            // Common-factor mode: all traces use the same x-axis factor (inverted to
            // 1/factor so the elapsed line is straight rather than hyperbolic). All
            // dots for a given boat form a vertical line at that boat's 1/factor.
            const getX = f => {
                const raw =
                    divXFactor === 'RF' ? f.rf :
                        divXFactor === 'BCF' ? f.bcf :
                            divXFactor === 'Allocated' ? focusedAllocValues.get(f.boatId) :
                                f.pf;
                return (raw != null && raw > 0) ? 1 / raw : null;
            };
            const plotFinishers = finishers
                .filter(f => getX(f) != null)
                .sort((a, b) => getX(a) - getX(b));
            if (plotFinishers.length === 0) {
                xAxisTitle = speedFactorAxisTitle(divXFactor === 'Allocated' ? '1/Allocated Handicap' : '1/' + divXFactor);
                return {traces, annotations, xAxisTitle};
            }

            const xs = plotFinishers.map(getX);
            const names = plotFinishers.map(f => f.sailNumber ? `${f.sailNumber} ${f.name}` : f.name);
            const elapsed = plotFinishers.map(f => f.elapsed / 60);
            const pfCorr = plotFinishers.map(f => f.pfCorrected != null ? f.pfCorrected / 60 : null);
            const rfCorr = plotFinishers.map(f => f.rfCorrected != null ? f.rfCorrected / 60 : null);
            // Per-set corrected times for this division group, aligned to plot xs.
            // Hidden sets (calc-header tickbox unchecked) are dropped here.
            const allocBundlesAtX = allocSets.filter(s => s.show !== false).map(s => {
                const corr = plotFinishers.map(f => {
                    const h = s.values.get(f.boatId);
                    return h != null ? f.elapsed * h / 60 : null;
                });
                const filtered = plotFinishers
                    .map((f, i) => ({
                        f, x: xs[i], y: corr[i],
                        name: names[i],
                        handicap: s.values.get(f.boatId),
                        correctedMin: corr[i]
                    }))
                    .filter(p => p.y != null);
                return {
                    name: s.name,
                    color: lightenColor(s.color, lighten),
                    focused: s.focused,
                    corr,
                    filtered
                };
            }).filter(b => b.filtered.length > 0);
            const boatCustom = plotFinishers.map(f => ({boatId: f.boatId}));

            if (showRaceElapsed) traces.push({
                x: xs, y: elapsed, mode: 'lines+markers', type: 'scatter', name: 'Elapsed' + suffix,
                legendgroup: 'elapsed' + suffix,
                line: {dash: 'dash', color: elapsedColor, width: 1.5}, marker: {size: 7},
                text: hoverTexts('Elapsed', elapsed, names), hoverinfo: 'none', customdata: boatCustom
            });
            if (showPfLine) traces.push({
                x: xs, y: pfCorr, mode: 'lines+markers', type: 'scatter', name: 'PF corrected' + suffix,
                legendgroup: 'pf' + suffix,
                line: {dash: 'solid', color: pfColor, width: 2}, marker: {size: 7},
                error_y: yErrArrays(plotFinishers, 'pf', 'rfWeight'),
                text: hoverTexts('PF corrected', pfCorr, names), hoverinfo: 'none', customdata: boatCustom
            });
            if (showRfLine && rfCorr.some(v => v != null)) {
                traces.push({
                    x: xs, y: rfCorr, mode: 'lines+markers', type: 'scatter', name: 'RF corrected' + suffix,
                    legendgroup: 'rf' + suffix,
                    line: {dash: 'dot', color: rfColor, width: 1.5}, marker: {size: 7},
                    error_y: yErrArrays(plotFinishers, 'rf', 'rfWeight'),
                    text: hoverTexts('RF corrected', rfCorr, names), hoverinfo: 'none', customdata: boatCustom
                });
            }
            allocBundlesAtX.forEach(b => {
                const traceName = (allocBundlesAtX.length > 1
                    ? `${b.name} corrected` : 'Allocated handicap corrected') + suffix;
                traces.push({
                    x: b.filtered.map(p => p.x),
                    y: b.filtered.map(p => p.y),
                    mode: 'lines+markers', type: 'scatter',
                    name: traceName,
                    legendgroup: `alloc:${b.name}` + suffix,
                    line: {dash: 'longdash', color: b.color, width: 2},
                    marker: {size: 8, symbol: 'square'},
                    text: b.filtered.map(p =>
                        `${esc(p.name)}<br>${esc(b.name)}: ${p.handicap.toFixed(4)}<br>Corrected: ${fmtTime(p.y * 60)}`),
                    hoverinfo: 'none',
                    customdata: b.filtered.map(p => ({boatId: p.f.boatId}))
                });
            });

            if (showPfLine) addPodiumTraces(traces, plotFinishers, xs, pfCorr, pfColor, 'none');
            allocBundlesAtX.forEach(b => {
                if (b.focused) {
                    addAllocPodiumTraces(traces, b.filtered,
                        b.filtered.map(p => p.x), b.filtered.map(p => p.y), b.color, 'none');
                }
            });

            if (showRaceTrendLine) {
                if (showRaceElapsed) {
                    const elapsedTrend = buildTrendTrace(
                        plotFinishers.map((f, i) => ({x: xs[i], y: elapsed[i]})),
                        'Elapsed trend' + suffix, elapsedColor);
                    if (elapsedTrend) traces.push(elapsedTrend);
                }
                if (showPfLine) {
                    const pfTrend = buildTrendTrace(
                        plotFinishers.map((f, i) => ({x: xs[i], y: pfCorr[i]})),
                        'PF corr trend' + suffix, pfColor);
                    if (pfTrend) traces.push(pfTrend);
                }
                if (showRfLine && rfCorr.some(v => v != null)) {
                    const rfTrend = buildTrendTrace(
                        plotFinishers.map((f, i) => ({x: xs[i], y: rfCorr[i]})),
                        'RF corr trend' + suffix, rfColor);
                    if (rfTrend) traces.push(rfTrend);
                }
                allocBundlesAtX.forEach(b => {
                    const traceName = (allocBundlesAtX.length > 1
                        ? `${b.name} corr trend` : 'Allocated corr trend') + suffix;
                    const allocTrend = buildTrendTrace(
                        plotFinishers.map((f, i) => ({x: xs[i], y: b.corr[i]})),
                        traceName, b.color,
                        {baseWidth: 3.5, hoverWidth: 7});
                    if (allocTrend) traces.push(allocTrend);
                });
            }

            annotations = plotFinishers.map((f, i) => {
                const ys = [];
                if (showRaceElapsed && elapsed[i] != null) ys.push(elapsed[i]);
                if (showPfLine && pfCorr[i] != null) ys.push(pfCorr[i]);
                if (showRfLine && rfCorr[i] != null) ys.push(rfCorr[i]);
                return {
                    // Above the boat's top-most point on screen: the largest time, or the
                    // smallest when the y axis is inverted.
                    x: xs[i], y: ys.length > 0 ? (getDivChartInvert() ? Math.min(...ys) : Math.max(...ys)) : 0,
                    text: f.name, textangle: -90,
                    xanchor: 'center', yanchor: 'bottom', yshift: 6,
                    showarrow: false, cliponaxis: false, font: {size: 11}
                };
            });

            xAxisTitle = speedFactorAxisTitle(divXFactor === 'Allocated' ? '1/Allocated Handicap' : '1/' + divXFactor);
        }
        return {traces, annotations, xAxisTitle};
    }

    let allTraces = [];
    let allAnnotations = [];
    let xAxisTitle = speedFactorAxisTitle('1/PF');
    groupEntries.forEach(([divName, groupFinishers], divIdx) => {
        const lighten = isMulti ? Math.min(0.5, divIdx * 0.18) : 0;
        const divLabel = isMulti ? (divName || 'Results') : null;
        const r = buildGroupTraces(groupFinishers, lighten, divLabel);
        allTraces = allTraces.concat(r.traces);
        allAnnotations = allAnnotations.concat(r.annotations);
        xAxisTitle = r.xAxisTitle;
    });

    const layout = {
        xaxis: {
            title: xAxisTitle,
            rangemode: getDivChartXFromZero() ? 'tozero' : 'normal',
            autorange: divChartAutorange()
        },
        yaxis: { title: 'Time (min)', tickformat: '.1f',
                 rangemode: getDivChartYFromZero() ? 'tozero' : 'normal',
                 autorange: divChartAutorange() },
        ...legendLayoutSettings(),
        margin: {t: 30, b: 50, l: 60, r: 20},
        hovermode: 'closest',
        annotations: allAnnotations
    };

    document.getElementById('division-section-races').style.display = '';
    Plotly.react('race-division-chart', allTraces, layout, {responsive: true});
    attachTrendHoverHandlers('race-division-chart');

    const raceDivDiv = document.getElementById('race-division-chart');
    raceDivDiv.removeAllListeners && raceDivDiv.removeAllListeners('plotly_click');
    raceDivDiv.on('plotly_click', (eventData) => {
        if (!eventData.points || !eventData.points.length) return;
        const pt = eventData.points[0];
        if (!pt.customdata || !pt.customdata.boatId) return;
        gotoEntity('boats', {id: pt.customdata.boatId});
    });
}

// ---- Handicap calculator on the races tab ----
//
// Calculator is initialised lazily once the first race is selected. Allocated handicaps
// persist in sessionStorage under ALLOCATED_HANDICAPS_KEY and are shared with the series
// tab and the boat-comparison page, so entries follow the user across views.

const ALLOCATED_HANDICAPS_KEY = 'pf.allocated.handicaps';

let raceCalcController = null;

function raceCalc() {
    if (raceCalcController) return raceCalcController;
    raceCalcController = HandicapCalc.create({
        section: document.getElementById('pf-calc'),
        table: document.querySelector('#pf-calc table'),
        showBestFit: false,
        sessionKey: ALLOCATED_HANDICAPS_KEY,
        fileInput: document.getElementById('handicap-file'),
        fileStatus: document.getElementById('file-status'),
        variantModeSelect: document.getElementById('handicap-variant-mode'),
        sourceVariantSelect: document.getElementById('handicap-source-variant'),
        downloadBtn: document.getElementById('download-handicaps-btn'),
        // Act on the ticked allocated set — disabled while none is ticked.
        setControls: ['clear-handicaps-btn', 'use-pf-btn', 'use-rf-btn']
            .map(id => document.getElementById(id)),
        downloadStatus: document.getElementById('download-status'),
        onChange: () => {
            if (lastRaceDivData) renderDivisionChart(lastRaceDivData);
        }
    });
    const clearBtn = document.getElementById('clear-handicaps-btn');
    if (clearBtn) clearBtn.addEventListener('click', () => raceCalcController.clearAll());
    const usePfBtn = document.getElementById('use-pf-btn');
    if (usePfBtn) usePfBtn.addEventListener('click', () => raceCalcController.useDisplayedFactor('pf'));
    const useRfBtn = document.getElementById('use-rf-btn');
    if (useRfBtn) useRfBtn.addEventListener('click', () => raceCalcController.useDisplayedFactor('rf'));
    return raceCalcController;
}

// Cached /api/comparison/race-boats response so division changes can re-filter
// without a network round trip.
let lastRaceBoatsResponse = null;

async function loadRaceHandicapCalc(raceId, divName) {
    if (!raceId) return;
    lastRaceBoatsResponse = await fetchJson('/api/comparison/race-boats?raceId=' + encodeURIComponent(raceId));
    applyRaceCalcDivision(divName);
}

function applyRaceCalcDivision(divName) {
    const data = lastRaceBoatsResponse;
    if (!data || !data.boats) return;
    const allDivisions = !divName || divName === '__all__';
    const filtered = data.boats.filter(b => allDivisions || (b.division || '') === divName);
    const boats = filtered.map(b => ({
        id: b.id,
        name: b.sailNumber ? `${b.sailNumber} ${b.name}` : b.name,
        sailNumber: b.sailNumber || null,
        boatName: b.name || null,
        designName: b.designName || null,
        designFlags: b.designFlags || '',
        division: b.division || null,
        variant: b.variant || 'spin',
        pf: b.pf,
        pfWeight: b.pfWeight,
        rf: b.rf,
        rfWeight: b.rfWeight,
        bestFit: null
    }));
    raceCalc().setBoats(boats);
    raceCalc().preferFactorOverEmptySet();   // an empty allocated set would chart nothing
    renderCompareButtons('race-compare-btn-container',
        filtered.map(b => ({
            id: b.id,
            label: b.sailNumber ? `${b.sailNumber} ${b.name}` : b.name,
            designId: b.designId || null,
            designName: b.designName || null,
            designFlags: b.designFlags || '',
        })),
        id => raceCalc().getBoatVariant(id));
    // Re-render division chart so the allocated line picks up any applied entries.
    if (lastRaceDivData) renderDivisionChart(lastRaceDivData);
}

// ---- Compare Boats / Compare Designs buttons (below handicap calculator) ----

const COMPARE_PALETTE = [
    '#3a7ec4', '#e67e22', '#27ae60', '#8e44ad', '#c0392b',
    '#16a085', '#d35400', '#2c3e50', '#f39c12', '#1abc9c'
];

// rows: [{id, label, designId, designName, designFlags}]
// variantOf(boatId), when given, is read on click: Compare Boats then opens each boat in the
// Spin/NS/2H variant it has here, so the handicaps carried over (saved with that variant)
// are not filtered out there as a variant mismatch.
function renderCompareButtons(containerId, rows, variantOf) {
    const container = document.getElementById(containerId);
    if (!container) return;
    container.innerHTML = '';
    if (!rows || rows.length === 0) return;

    const boatBtn = document.createElement('button');
    boatBtn.textContent = `Compare ${rows.length} boat${rows.length === 1 ? '' : 's'}…`;
    boatBtn.style.cssText = 'padding:4px 12px;';
    boatBtn.onclick = () => {
        const items = rows.map((r, i) => ({
            type: 'boat',
            id: r.id,
            label: r.label,
            color: COMPARE_PALETTE[i % COMPARE_PALETTE.length],
            ...(variantOf ? {initialVariant: variantOf(r.id), forceVariant: true} : {})
        }));
        sessionStorage.setItem('pf-comparison-items', JSON.stringify(items));
        window.location.href = '/comparison.html';
    };
    container.appendChild(boatBtn);

    const seenDesigns = new Map();
    rows.forEach(r => {
        if (r.designId && !seenDesigns.has(r.designId))
            seenDesigns.set(r.designId, (r.designName || r.designId) + (r.designFlags || ''));
    });
    if (seenDesigns.size > 0) {
        const designBtn = document.createElement('button');
        designBtn.textContent = `Compare ${seenDesigns.size} design${seenDesigns.size === 1 ? '' : 's'}…`;
        designBtn.style.cssText = 'margin-left:0.5rem;padding:4px 12px;';
        designBtn.onclick = () => {
            const items = [...seenDesigns.entries()].map(([id, label], i) => ({
                type: 'design',
                id,
                label,
                color: COMPARE_PALETTE[i % COMPARE_PALETTE.length]
            }));
            sessionStorage.setItem('pf-designComparison-items', JSON.stringify(items));
            window.location.href = '/design-comparison.html';
        };
        container.appendChild(designBtn);
    }
}

// ---- Series chart ----

let seriesChartData = null;  // last loaded series chart response
let seriesCurrentDivision = null;  // division name currently displayed
let seriesPfCalcController = null;

function seriesPfCalc() {
    if (seriesPfCalcController) return seriesPfCalcController;
    seriesPfCalcController = HandicapCalc.create({
        section: document.getElementById('series-pf-calc'),
        table: document.querySelector('#series-pf-calc table'),
        showBestFit: false,
        sessionKey: ALLOCATED_HANDICAPS_KEY,
        fileInput: document.getElementById('series-handicap-file'),
        fileStatus: document.getElementById('series-file-status'),
        downloadBtn: document.getElementById('series-download-handicaps-btn'),
        // Act on the ticked allocated set — disabled while none is ticked.
        setControls: ['series-clear-handicaps-btn', 'series-use-pf-btn', 'series-use-rf-btn']
            .map(id => document.getElementById(id)),
        downloadStatus: document.getElementById('series-download-status'),
        onChange: () => {
            // Re-render only the chart; the calc has already updated its own DOM.
            if (seriesChartData && seriesCurrentDivision != null)
                renderSeriesChartForDivision(seriesCurrentDivision, {refreshCalc: false});
        }
    });
    const clearBtn = document.getElementById('series-clear-handicaps-btn');
    if (clearBtn) clearBtn.addEventListener('click', () => seriesPfCalcController.clearAll());
    const usePfBtn = document.getElementById('series-use-pf-btn');
    if (usePfBtn) usePfBtn.addEventListener('click', () => seriesPfCalcController.useDisplayedFactor('pf'));
    const useRfBtn = document.getElementById('series-use-rf-btn');
    if (useRfBtn) useRfBtn.addEventListener('click', () => seriesPfCalcController.useDisplayedFactor('rf'));
    return seriesPfCalcController;
}

async function loadSeriesChart(seriesId) {
    const section = document.getElementById('series-chart-section');
    const label = document.getElementById('series-chart-label');
    label.textContent = 'Loading series chart…';
    section.style.display = '';

    const data = await fetchJson('/api/series/chart?seriesId=' + encodeURIComponent(seriesId));
    if (!data || !data.races || data.races.length === 0) {
        label.textContent = 'No chart data available for this series.';
        document.getElementById('series-division-select').innerHTML = '';
        Plotly.purge('series-chart');
        showSeriesTrendSummary(null);
        seriesPfCalc().setBoats([]);
        renderCompareButtons('series-compare-btn-container', []);
        return;
    }

    seriesChartData = data;
    label.textContent = (data.seriesName || seriesId) + ' — ' + data.club;

    // Collect unique division names across all races, preserving first-seen order
    const divNameSet = new Set();
    data.races.forEach(r => r.divisions.forEach(d => divNameSet.add(d.name || '')));
    const divNames = [...divNameSet];

    const sel = document.getElementById('series-division-select');
    const opts = divNames.map(n => `<option value="${esc(n)}">${esc(n || '—')}</option>`);
    if (divNames.length > 1) opts.push(`<option value="__all__">All</option>`);
    sel.innerHTML = opts.join('');

    // A multi-division series opens on All, unless a share link named a division.
    const initialDiv = pendingSeriesDivision != null && (divNames.includes(pendingSeriesDivision)
            || (pendingSeriesDivision === '__all__' && divNames.length > 1))
        ? pendingSeriesDivision
        : divNames.length > 1 ? '__all__' : (divNames[0] || '');
    pendingSeriesDivision = null;
    sel.value = initialDiv;
    renderSeriesChartForDivision(initialDiv);
    section.scrollIntoView({behavior: 'smooth', block: 'start'});
}

function onSeriesDivisionChange() {
    const divName = document.getElementById('series-division-select').value;
    renderSeriesChartForDivision(divName);
}

// Build a unique-by-boatId list of {id, name, sailNumber, boatName, pf, rf, variant} for the calc.
// When divName is "__all__", aggregates boats from every division in the series.
// variant is the most-frequent variant across all the boat's appearances in the selected division.
function buildSeriesCalcBoats(data, divName) {
    const allDivisions = divName === '__all__';
    // First pass: collect all appearances per boat (for most-frequent variant and pf-per-variant).
    const appearances = new Map(); // boatId → [{variant, pf, pfWeight, rf, rfWeight, ...}]
    data.races.forEach(race => {
        const divs = allDivisions ? race.divisions
            : race.divisions.filter(d => (d.name || '') === divName);
        divs.forEach(div => {
            (div.finishers || []).forEach(f => {
                if (!f.boatId || f.pf == null) return;
                if (!appearances.has(f.boatId)) appearances.set(f.boatId, []);
                appearances.get(f.boatId).push(f);
            });
        });
    });

    const result = [];
    appearances.forEach((finishers, boatId) => {
        // Most-frequent variant.
        const counts = {};
        finishers.forEach(f => {
            const v = f.variant || 'spin';
            counts[v] = (counts[v] || 0) + 1;
        });
        const dominantVariant = Object.entries(counts).sort((a, b) => b[1] - a[1])[0][0];
        // Pick pf/rf from first appearance with the dominant variant.
        const best = finishers.find(f => (f.variant || 'spin') === dominantVariant) || finishers[0];
        const first = finishers[0];
        result.push({
            id: boatId,
            name: first.sailNumber ? `${first.sailNumber} ${first.name || ''}`.trim() : (first.name || boatId),
            sailNumber: first.sailNumber || null,
            boatName: first.name || null,
            designId: first.designId || null,
            designName: first.designName || null,
            designFlags: first.designFlags || '',
            variant: dominantVariant,
            pf: best.pf,
            pfWeight: best.pfWeight,
            rf: best.rf != null ? best.rf : null,
            rfWeight: best.rfWeight,
            bestFit: null
        });
    });
    return result;
}

// Finishers for a given race under the current division selection. When divName is
// "__all__" combines finishers from every division.
function getRaceFinishers(race, divName) {
    if (divName === '__all__')
        return (race.divisions || []).flatMap(d => d.finishers || []);
    const div = (race.divisions || []).find(d => (d.name || '') === divName);
    return div ? (div.finishers || []) : [];
}

function renderSeriesChartForDivision(divName, opts) {
    const data = seriesChartData;
    if (!data) return;
    seriesCurrentDivision = divName;

    if (!opts || opts.refreshCalc !== false) {
        const calcBoats = buildSeriesCalcBoats(data, divName);
        seriesPfCalc().setBoats(calcBoats);
        seriesPfCalc().preferFactorOverEmptySet();   // an empty allocated set would chart nothing
        renderCompareButtons('series-compare-btn-container',
            calcBoats.map(b => ({
                id: b.id,
                label: b.name,
                designId: b.designId,
                designName: b.designName,
                designFlags: b.designFlags,
            })),
            id => seriesPfCalc().getBoatVariant(id));
    }
    // [{name, color, focused, show, values}] — `show` flags come from calc-header tickboxes.
    const allocSets = seriesPfCalc().getAllSets();
    const visibleAllocSets = allocSets.filter(s => s.show !== false);
    const showPfLine = seriesPfCalc().getShowPf();
    const showRfLine = seriesPfCalc().getShowRf();
    // With no calc column ticked there is nothing corrected to plot — fall back to the
    // uncorrected (elapsed) times so the chart is never empty.
    const plotElapsed = showSeriesElapsed
        || (!showPfLine && !showRfLine && visibleAllocSets.length === 0);
    let anyRfData = false;

    // X-factor selector: collect available factors across all currently-shown finishers,
    // populate the dropdown, then build a per-line x mapping. In default mode ('---')
    // each line uses its own natural factor (PF/RF/BCF/PF). In common mode every line
    // is plotted at 1/divXFactor, so corrected-time lines tilt and the elapsed line
    // straightens out only when divXFactor matches its natural factor.
    const focusedAlloc = visibleAllocSets.find(s => s.focused) || null;
    const allShownFinishers = [];
    data.races.forEach(r => (r.divisions || []).forEach(d => {
        if (divName === '__all__' || (d.name || '') === divName)
            (d.finishers || []).forEach(f => allShownFinishers.push(f));
    }));
    const anyRfOpt = allShownFinishers.some(f => f.rf != null && f.rfCorrected != null);
    const anyBcfOpt = allShownFinishers.some(f => f.bcf != null);
    const anyAllocOpt = !!focusedAlloc
        && allShownFinishers.some(f => focusedAlloc.values.has(f.boatId));
    const seriesXSelect = document.getElementById('series-div-xfactor');
    if (seriesXSelect) {
        const xOpts = ['---', 'PF',
            ...(anyRfOpt ? ['RF'] : []),
            ...(anyBcfOpt ? ['BCF'] : []),
            ...(anyAllocOpt ? ['Allocated'] : [])
        ];
        if (!xOpts.includes(divXFactor)) divXFactor = '---';
        if (seriesXSelect.options.length !== xOpts.length ||
            [...seriesXSelect.options].map(o => o.value).join() !== xOpts.join()) {
            seriesXSelect.innerHTML = xOpts.map(o => `<option value="${o}">${o}</option>`).join('');
        }
        seriesXSelect.value = divXFactor;
    }
    const useCommon = divXFactor !== '---';

    function xOf(f, lineFactor) {
        const factor = useCommon ? divXFactor : lineFactor;
        const raw = factor === 'RF' ? f.rf
            : factor === 'BCF' ? f.bcf
                : factor === 'Allocated' ? (focusedAlloc ? focusedAlloc.values.get(f.boatId) : null)
                    : f.pf;
        return (raw != null && raw > 0) ? 1 / raw : null;
    }

    // Colour palette for races
    const raceColors = [
        '#2255aa', '#c47900', '#2ca02c', '#d62728', '#9467bd',
        '#8c564b', '#e377c2', '#7f7f7f', '#bcbd22', '#17becf',
        '#ff7f0e', '#1f77b4', '#aec7e8', '#ffbb78', '#98df8a'
    ];

    const podiumSymbols = ['star', 'diamond', 'triangle-up'];
    const podiumSizes = [14, 12, 11];
    const podiumLabels = ['1st', '2nd', '3rd'];

    // In "All" mode each (race, division) gets its own line so divisions don't join.
    // Divisions of the same race share the race's hue, lightening with division index.
    const allDivisions = divName === '__all__';
    const seriesDivOrder = allDivisions ? (() => {
        const seen = new Set();
        const ordered = [];
        data.races.forEach(r => (r.divisions || []).forEach(d => {
            const n = d.name || '';
            if (!seen.has(n)) {
                seen.add(n);
                ordered.push(n);
            }
        }));
        return ordered;
    })() : [];

    const traces = [];
    const allocatedLegendShownFor = new Set();
    const podiumLegendShownFor = new Set();
    data.races.forEach((race, raceIdx) => {
        const baseColor = raceColors[raceIdx % raceColors.length];
        const raceLabel = race.raceName || race.date || race.raceId;

        const divsToPlot = allDivisions
            ? (race.divisions || [])
            : (race.divisions || []).filter(d => (d.name || '') === divName);

        divsToPlot.forEach(div => {
            const groupDivName = div.name || '';
            const lighten = allDivisions
                ? Math.min(0.5, seriesDivOrder.indexOf(groupDivName) * 0.18)
                : 0;
            const color = lightenColor(baseColor, lighten);
            const groupKey = allDivisions ? `race-${raceIdx}-div-${groupDivName}` : `race-${raceIdx}`;
            const traceName = allDivisions
                ? `${raceLabel} — ${groupDivName || 'Results'}`
                : raceLabel;

            const finishers = (div.finishers || [])
                .filter(f => f.pf != null && f.pfCorrected != null && xOf(f, 'PF') != null)
                .slice()
                .sort((a, b) => xOf(a, 'PF') - xOf(b, 'PF'));
            if (finishers.length === 0) return;

            const sorted = finishers.map((f, i) => ({i, t: f.pfCorrected}))
                .sort((a, b) => a.t - b.t);

            // Default ('---') mode: each line plots at its own factor — PF here, RF/BCF/PF
            // for the lines below — so corrected lines stay flat and elapsed is straight.
            // Common mode: all lines plot at 1/divXFactor, so divergences become visible.
            const xs = finishers.map(f => xOf(f, 'PF'));
            const ys = finishers.map(f => f.pfCorrected / 60);
            const texts = finishers.map(f =>
                `${f.sailNumber ? f.sailNumber + ' ' : ''}${esc(f.name || '')}<br>${esc(raceLabel)}`
                + (allDivisions ? `<br>Division: ${esc(groupDivName || 'Results')}` : '')
                + `<br>PF corrected: ${fmtTime(f.pfCorrected)}`
            );
            const boatCustom = finishers.map(f => ({boatId: f.boatId}));

            if (showPfLine) traces.push({
                x: xs, y: ys,
                mode: 'lines+markers', type: 'scatter',
                name: traceName,
                meta: {dataset: 'PF corrected'},
                legendgroup: groupKey,
                line: {dash: 'solid', color: color, width: 1.5},
                marker: {size: 5},
                text: texts,
                hoverinfo: 'none',
                customdata: boatCustom
            });

            // RF corrected line per (race, division). In default mode plotted at x=1/RF
            // per finisher (each line at its own factor — same convention as the natural-mode
            // division chart); in common mode plotted at xOf using the chosen factor.
            const rfRows = finishers
                .filter(f => f.rf != null && f.rf > 0 && f.rfCorrected != null && xOf(f, 'RF') != null)
                .slice()
                .sort((a, b) => xOf(a, 'RF') - xOf(b, 'RF'));
            if (rfRows.length > 0) anyRfData = true;
            if (showRfLine && rfRows.length > 0) {
                const rXs = rfRows.map(f => xOf(f, 'RF'));
                const rYs = rfRows.map(f => f.rfCorrected / 60);
                const rTexts = rfRows.map(f =>
                    `${f.sailNumber ? f.sailNumber + ' ' : ''}${esc(f.name || '')}<br>${esc(raceLabel)}`
                    + (allDivisions ? `<br>Division: ${esc(groupDivName || 'Results')}` : '')
                    + `<br>RF corrected: ${fmtTime(f.rfCorrected)}`);
                traces.push({
                    x: rXs, y: rYs,
                    mode: 'lines+markers', type: 'scatter',
                    name: traceName + ' (RF)',
                    meta: {dataset: 'RF corrected'},
                    legendgroup: groupKey + ':rf',
                    line: {dash: 'dot', color: color, width: 1.25},
                    marker: {size: 4},
                    text: rTexts,
                    hoverinfo: 'none',
                    customdata: rfRows.map(f => ({boatId: f.boatId}))
                });
            }

            // Optional Elapsed line per (race, division). In default mode plotted at
            // x=1/BCF so it is a straight line (elapsed = T₀ × 1/BCF); in common mode
            // plotted at xOf using the chosen factor. Skipped when the series-tab Elapsed
            // tickbox is off while some calc column is ticked, or finishers don't carry BCF
            // (older cached payloads).
            if (plotElapsed) {
                const elapsedRows = finishers
                    .filter(f => f.bcf != null && f.bcf > 0 && f.elapsed != null && f.elapsed > 0 && xOf(f, 'BCF') != null)
                    .slice()
                    .sort((a, b) => xOf(a, 'BCF') - xOf(b, 'BCF'));
                if (elapsedRows.length > 0) {
                    const eXs = elapsedRows.map(f => xOf(f, 'BCF'));
                    const eYs = elapsedRows.map(f => f.elapsed / 60);
                    const eTexts = elapsedRows.map(f =>
                        `${f.sailNumber ? f.sailNumber + ' ' : ''}${esc(f.name || '')}<br>${esc(raceLabel)}`
                        + (allDivisions ? `<br>Division: ${esc(groupDivName || 'Results')}` : '')
                        + `<br>Elapsed: ${fmtTime(f.elapsed)}`);
                    traces.push({
                        x: eXs, y: eYs,
                        mode: 'lines+markers', type: 'scatter',
                        name: traceName + ' (elapsed)',
                        meta: {dataset: 'Elapsed'},
                        legendgroup: groupKey + ':elapsed',
                        line: {dash: 'dash', color: color, width: 1},
                        marker: {size: 4},
                        text: eTexts,
                        hoverinfo: 'none',
                        customdata: elapsedRows.map(f => ({boatId: f.boatId}))
                    });
                }
            }

            // Allocated-handicap corrected line(s) for this (race, division) — one per set.
            // Single-set keeps the existing race-coloured dashed line; multi-set switches to
            // the set's palette colour so different sets are distinguishable across races.
            visibleAllocSets.forEach(s => {
                const allocPts = finishers
                    .filter(f => s.values.has(f.boatId) && f.elapsed != null && f.elapsed > 0
                        && xOf(f, 'PF') != null)
                    .map(f => ({
                        f,
                        handicap: s.values.get(f.boatId),
                        correctedMin: f.elapsed * s.values.get(f.boatId) / 60
                    }))
                    .sort((a, b) => xOf(a.f, 'PF') - xOf(b.f, 'PF'));
                if (allocPts.length === 0) return;
                const allocColor = visibleAllocSets.length > 1
                    ? lightenColor(s.color, lighten) : color;
                const allocLegendKey = (allDivisions ? `allocated-${groupDivName}` : 'allocated')
                    + `:${s.name}`;
                const traceLabel = visibleAllocSets.length > 1
                    ? `${s.name}${allDivisions ? ' — ' + (groupDivName || 'Results') : ''}`
                    : (allDivisions ? `Allocated — ${groupDivName || 'Results'}` : 'Allocated corrected');
                traces.push({
                    x: allocPts.map(p => xOf(p.f, 'PF')),
                    y: allocPts.map(p => p.correctedMin),
                    mode: 'lines+markers', type: 'scatter',
                    name: traceLabel,
                    // points: what Flatten slope needs to express this line's slope in the
                    // handicaps (x, elapsed minutes and boat of each point).
                    meta: {dataset: `${s.name} corrected`, setIdx: allocSets.indexOf(s),
                        points: allocPts.map(p => ({boatId: p.f.boatId, x: xOf(p.f, 'PF'), e: p.f.elapsed / 60}))},
                    legendgroup: allocLegendKey,
                    showlegend: !allocatedLegendShownFor.has(allocLegendKey),
                    line: {dash: 'dash', color: allocColor, width: 1.5},
                    marker: {size: 5, symbol: 'square'},
                    text: allocPts.map(p =>
                        `${p.f.sailNumber ? p.f.sailNumber + ' ' : ''}${esc(p.f.name || '')}<br>${esc(raceLabel)}`
                        + (allDivisions ? `<br>Division: ${esc(groupDivName || 'Results')}` : '')
                        + `<br>${esc(s.name)}: ${p.handicap.toFixed(4)}`
                        + `<br>Corrected: ${fmtTime(p.correctedMin * 60)}`),
                    hoverinfo: 'none',
                    customdata: allocPts.map(p => ({boatId: p.f.boatId}))
                });
                allocatedLegendShownFor.add(allocLegendKey);
            });

            // Podium markers (1st/2nd/3rd fastest corrected times in this group). Hidden
            // when the PF dataset itself is hidden — they sit on the PF-corrected line.
            if (!showPfLine) return;
            for (let p = 0; p < Math.min(3, sorted.length); p++) {
                const f = finishers[sorted[p].i];
                const podiumKey = podiumLabels[p];
                traces.push({
                    x: [xOf(f, 'PF')], y: [f.pfCorrected / 60],
                    mode: 'markers', type: 'scatter',
                    name: podiumKey,
                    legendgroup: podiumKey,
                    showlegend: !podiumLegendShownFor.has(podiumKey),
                    marker: {
                        symbol: podiumSymbols[p], size: podiumSizes[p],
                        color: color,
                        line: {color: '#fff', width: 1.5}
                    },
                    text: [`${podiumKey}: ${f.sailNumber ? f.sailNumber + ' ' : ''}${esc(f.name || '')}`
                    + `<br>${esc(raceLabel)}`
                    + (allDivisions ? `<br>Division: ${esc(groupDivName || 'Results')}` : '')
                    + `<br>PF corrected: ${fmtTime(f.pfCorrected)}`],
                    hoverinfo: 'none',
                    customdata: [{boatId: f.boatId}]
                });
                podiumLegendShownFor.add(podiumKey);
            }
        });
    });

    // Flatten slope works on the one ticked allocated set's lines — not when the x-axis is
    // the allocated handicap itself, since x would then move with the handicaps.
    lastSeriesAllocTraces = traces.filter(t => t.meta && t.meta.points);
    const flattenBtn = document.getElementById('series-flatten-btn');
    // Nor on the BCF axis: x then comes from each race's result, so every corrected line
    // slopes up by construction and flattening that slope would be meaningless.
    if (flattenBtn) flattenBtn.disabled = lastSeriesAllocTraces.length === 0
        || divXFactor === 'Allocated' || divXFactor === 'BCF';

    if (traces.length === 0) {
        Plotly.purge('series-chart');
        showSeriesTrendSummary(null);
        return;
    }

    if (showSeriesTrend) {
        // A least-squares trend for every race line shown (PF / RF corrected, elapsed,
        // allocated), in the line's colour and legend group. The race lines and podium
        // markers fade so the trends stand out.
        const dataTraces = traces.slice();
        const fits = [];
        dataTraces.forEach(t => {
            t.opacity = 0.25;
            if (t.mode !== 'lines+markers') return;
            const trend = linearFitTrace(t);
            if (!trend) return;
            traces.push(trend);
            fits.push({dataset: t.meta && t.meta.dataset, slope: trend.meta.slope, n: trend.meta.n});
        });
        showSeriesTrendSummary(fits);
    } else {
        showSeriesTrendSummary(null);
    }

    const layout = {
        xaxis: {
            title: speedFactorAxisTitle(useCommon
                ? (divXFactor === 'Allocated' ? '1/Allocated Handicap' : '1/' + divXFactor)
                : (showRfLine && anyRfData ? '1/PF, 1/RF' : '1/PF')),
            rangemode: getDivChartXFromZero() ? 'tozero' : 'normal',
            autorange: divChartAutorange()
        },
        yaxis: {
            title: 'PF Corrected Time (min)', tickformat: '.1f',
            rangemode: getDivChartYFromZero() ? 'tozero' : 'normal',
            autorange: divChartAutorange()
        },
        ...legendLayoutSettings(),
        margin: {t: 30, b: 50, l: 60, r: 20},
        hovermode: 'closest'
    };

    Plotly.react('series-chart', traces, layout, {responsive: true});
    attachTrendHoverHandlers('series-chart');

    const seriesChartDiv = document.getElementById('series-chart');
    seriesChartDiv.removeAllListeners && seriesChartDiv.removeAllListeners('plotly_click');
    seriesChartDiv.on('plotly_click', (eventData) => {
        if (!eventData.points || !eventData.points.length) return;
        const pt = eventData.points[0];
        if (!pt.customdata || !pt.customdata.boatId) return;
        gotoEntity('boats', {id: pt.customdata.boatId});
    });
}

/**
 * The least-squares trend of one series-chart line: a solid line in the trace's colour across
 * its x range, in its legend group (so hiding the line from the legend hides its trend too).
 * Returns null with fewer than two points.
 */
function linearFitTrace(t) {
    const xs = [], ys = [];
    (t.x || []).forEach((x, i) => {
        const y = t.y[i];
        if (x != null && y != null && isFinite(x) && isFinite(y)) {
            xs.push(x);
            ys.push(y);
        }
    });
    const slope = olsSlope(xs, ys);
    if (slope == null || !isFinite(slope)) return null;
    const mx = xs.reduce((a, b) => a + b, 0) / xs.length;
    const my = ys.reduce((a, b) => a + b, 0) / ys.length;
    const trend = trendLineTrace(slope, my - slope * mx, Math.min(...xs), Math.max(...xs),
        `${t.name} trend`, (t.line && t.line.color) || '#333',
        {dash: 'solid', baseWidth: 3, hoverWidth: 6, showlegend: false});
    trend.legendgroup = t.legendgroup;
    trend.meta.slope = slope;
    trend.meta.n = xs.length;
    return trend;
}

let lastSeriesAllocTraces = [];

/**
 * The boat-weighted average of the race trend slopes of the given allocated lines, as a
 * linear function of the handicaps: returns Map boatId → c with slope = Σ c[b]·h[b]. Each
 * line's OLS slope of y = elapsed·h against x is Σ a_i·e_i·h_i with a_i = (x_i − x̄)/Σ(x − x̄)²,
 * and lines are weighted by their number of points, as in showSeriesTrendSummary.
 */
function seriesSlopeCoefficients(allocTraces) {
    const lines = allocTraces.map(t => t.meta.points.filter(p => p.x != null && isFinite(p.x)))
        .filter(pts => {
            if (pts.length < 2) return false;
            const mx = pts.reduce((a, p) => a + p.x, 0) / pts.length;
            return pts.some(p => p.x !== mx);
        });
    const total = lines.reduce((a, pts) => a + pts.length, 0);
    const c = new Map();
    lines.forEach(pts => {
        const mx = pts.reduce((a, p) => a + p.x, 0) / pts.length;
        const ssx = pts.reduce((a, p) => a + (p.x - mx) ** 2, 0);
        pts.forEach(p => c.set(p.boatId,
            (c.get(p.boatId) || 0) + (pts.length / total) * ((p.x - mx) / ssx) * p.e));
    });
    return c;
}

function onSeriesFlattenSlope() {
    const status = document.getElementById('series-flatten-status');
    const traces = lastSeriesAllocTraces;
    if (!traces || traces.length === 0) return;
    const setIdx = traces[0].meta.setIdx;
    const calc = seriesPfCalc();
    const h0 = calc.getAllSets()[setIdx].values;
    const h = HandicapCalc.tiltToZeroLinear(h0, seriesSlopeCoefficients(traces));
    if (!h) {
        if (status) status.textContent = 'No tilt of the handicaps (keeping their order) levels the slope.';
        return;
    }
    let changed = 0, maxPct = 0;
    h.forEach((v, b) => {
        const pct = Math.abs(v / h0.get(b) - 1) * 100;
        if (pct > 0.005) changed++;
        maxPct = Math.max(maxPct, pct);
    });
    calc.setSetValues(setIdx, h);
    if (status) status.textContent = `Adjusted ${changed} handicap${changed === 1 ? '' : 's'}, by at most ${maxPct.toFixed(2)}%.`;
}

/**
 * Shows, per dataset (PF corrected, an allocated set, …), the weighted average slope of its
 * race trend lines — each race weighted by its number of boats — under the series chart
 * title. A slope near 0 means corrected time does not drift with speed: the handicaps are
 * fair to fast and slow boats alike. fits null hides it.
 */
function showSeriesTrendSummary(fits) {
    const el = document.getElementById('series-trend-summary');
    if (!el) return;
    if (!fits || fits.length === 0) {
        el.style.display = 'none';
        el.textContent = '';
        return;
    }
    const byDataset = new Map();
    fits.forEach(f => {
        const key = f.dataset || 'Trend';
        const acc = byDataset.get(key) || {sum: 0, n: 0, lines: 0};
        acc.sum += f.slope * f.n;
        acc.n += f.n;
        acc.lines++;
        byDataset.set(key, acc);
    });
    el.innerHTML = 'Weighted average trend slope (min per unit of x, races weighted by boats)'
        + (divXFactor === 'BCF'
            ? ' <span style="color:#a04020;">— on the BCF axis these slopes come from the results themselves'
              + ' and do not measure fairness; use PF, RF or Allocated</span>'
            : '')
        + ': '
        + [...byDataset.entries()].map(([name, a]) =>
            `<b>${esc(name)}</b> ${(a.sum / a.n).toFixed(2)} `
            + `<span style="color:#777;">(${a.lines} line${a.lines === 1 ? '' : 's'}, ${a.n} boats)</span>`)
            .join(' &nbsp;·&nbsp; ');
    el.style.display = '';
}

function olsSlope(xs, ys) {
    const n = xs.length;
    if (n < 2) return null;
    let sx = 0, sy = 0;
    for (let i = 0; i < n; i++) { sx += xs[i]; sy += ys[i]; }
    const mx = sx / n, my = sy / n;
    let num = 0, den = 0;
    for (let i = 0; i < n; i++) {
        const dx = xs[i] - mx;
        num += dx * (ys[i] - my);
        den += dx * dx;
    }
    return den > 0 ? num / den : null;
}

// Browse-page chart resizers — handler lives in common.js.
document.addEventListener('DOMContentLoaded', () => {
    initChartResize('race-division-chart', 600);
    initChartResize('series-chart', 500);
});

// ---- Debugging tools (remove in production) ----

function installDevTools() {
    if (window.pfDevTools) return;
    const s = window.pfDevTools = {
        enabled: true,
        traces: {},
        init() {
            this.enabled = true;
            this.log('--- Performance Forum Dev Tools ---');
            this.log('Version: ' + (window.PF_DEV_VERSION || 'dev build'));
            this.log('Env: ' + (window.PF_ENV || 'unknown'));
            this.log('User: ' + (window.pfAuth?.user?.email || 'guest'));
            this.log('---');
            this.patchFetch();
            this.patchXhr();
            this.patchConsole();
            this.patchTable();
            this.patchPlotly();
            this.patchHandicapCalc();
        },
        log(...args) {
            if (!this.enabled) return;
            console.log('[PF DevTools]', ...args);
        },
        group(name) {
            if (!this.enabled) return;
            console.groupCollapsed('[PF DevTools] ' + name);
        },
        groupEnd() {
            if (!this.enabled) return;
            console.groupEnd();
        },
        time(label) {
            if (!this.enabled) return;
            console.time('[PF DevTools] ' + label);
        },
        timeEnd(label) {
            if (!this.enabled) return;
            console.timeEnd('[PF DevTools] ' + label);
        },
        patchFetch() {
            if (!this.enabled) return;
            const orig = window.fetch;
            const dev = (...args) => {
                const start = performance.now();
                return orig(...args).then(res => {
                    const url = args[0];
                    const clone = res.clone();
                    clone.json().then(data => {
                        if (data && data.traceId) {
                            this.log('Fetch: ' + url);
                            this.log(' → ' + data.traceId);
                            this.log(' → ', data);
                        }
                    });
                    this.log('Fetch: ' + url + ' (' + res.status + ')');
                    this.log(' → Duration: ' + (performance.now() - start).toFixed(2) + 'ms');
                    return res;
                });
            };
            window.fetch = dev;
        },
        patchXhr() {
            if (!this.enabled) return;
            const origOpen = XMLHttpRequest.prototype.open;
            const origSend = XMLHttpRequest.prototype.send;
            const devOpen = function (...args) {
                this._url = args[1];
                this._method = args[0];
                return origOpen.apply(this, args);
            };
            const devSend = function (...args) {
                const xhr = this;
                const start = performance.now();
                const url = this._url;
                const method = this._method;
                const logResponse = (res) => {
                    if (res && res.traceId) {
                        console.log('XHR: ' + url);
                        console.log(' → ' + res.traceId);
                        console.log(' → ', res);
                    }
                };
                const onload = function () {
                    logResponse(xhr.response);
                    console.log('XHR: ' + url + ' (' + xhr.status + ')');
                    console.log(' → Duration: ' + (performance.now() - start).toFixed(2) + 'ms');
                };
                if (this.addEventListener) {
                    this.addEventListener('load', onload);
                } else {
                    this.onload = onload;
                }
                return origSend.apply(this, args);
            };
            XMLHttpRequest.prototype.open = devOpen;
            XMLHttpRequest.prototype.send = devSend;
        },
        patchConsole() {
            if (!this.enabled) return;
            const origLog = console.log;
            console.log = (...args) => {
                origLog.apply(console, args);
                if (args.length > 0 && typeof args[0] === 'string' && args[0].startsWith('Fetch: ')) {
                    const url = args[0].substring(7);
                    const traceId = args[1];
                    const data = args[2];
                    if (traceId && data) {
                        this.traces[traceId] = data;
                    }
                }
            };
        },
        patchTable() {
            if (!this.enabled) return;
            const origTable = console.table;
            console.table = (...args) => {
                origTable.apply(console, args);
                if (args.length > 0 && typeof args[0] === 'object') {
                    const data = args[0];
                    if (data && data.traceId) {
                        this.log('Table: ' + data.traceId);
                        this.log(' → ', data);
                    }
                }
            };
        },
        patchPlotly() {
            if (!this.enabled || typeof Plotly === 'undefined') return;
            const origNewPlot = Plotly.newPlot;
            Plotly.newPlot = function (...args) {
                const traceIds = args[1]?.map(t => t.name).filter(Boolean);
                const divId = args[0]?.id;
                const key = divId + (traceIds ? '|' + traceIds.join('|') : '');
                if (key) {
                    this.traces[key] = {divId, traceIds};
                }
                return origNewPlot.apply(this, args);
            };
            const origReact = Plotly.react;
            Plotly.react = function (...args) {
                const traceIds = args[1]?.map(t => t.name).filter(Boolean);
                const divId = args[0]?.id;
                const key = divId + (traceIds ? '|' + traceIds.join('|') : '');
                if (key) {
                    this.traces[key] = {divId, traceIds};
                }
                return origReact.apply(this, args);
            };
        },
        patchHandicapCalc() {
            if (!this.enabled || typeof HandicapCalc === 'undefined') return;
            const origCreate = HandicapCalc.create;
            HandicapCalc.create = function (...args) {
                const instance = origCreate.apply(this, args);
                const origSetBoats = instance.setBoats;
                instance.setBoats = function (boats) {
                    const traceId = 'handicap-calc';
                    if (boats && boats.length > 0) {
                        const boatIds = boats.map(b => b.id).join(',');
                        this.traces[traceId] = {boatIds};
                    }
                    return origSetBoats.apply(this, arguments);
                };
                return instance;
            };
        }
    };
    s.init();
}

// ---- Debugging tools UI ----

function showDevTools() {
    const panel = document.getElementById('dev-tools-panel');
    panel.style.display = '';
    panel.scrollIntoView({behavior: 'smooth', block: 'start'});
    installDevTools();
}

function hideDevTools() {
    const panel = document.getElementById('dev-tools-panel');
    panel.style.display = 'none';
}

function toggleDevTools() {
    const panel = document.getElementById('dev-tools-panel');
    if (panel.style.display === 'none' || panel.style.display === '') {
        showDevTools();
    } else {
        hideDevTools();
    }
}

// ---- Global event listeners (for debug UI) ----

document.addEventListener('DOMContentLoaded', () => {
    const toggleBtn = document.getElementById('dev-tools-toggle');
    if (toggleBtn) {
        toggleBtn.addEventListener('click', toggleDevTools);
    }
});

// ---- Initial load ----
//
// The page entity is set by window.PF_ENTITY in each HTML file. URL params on top:
//   ?id=<X>          → load detail for this entity (loadDetail).
//   ?<other>Id=<X>   → setFilter for the foreign key (designId / clubId / seriesId /
//                      boatId), with optional &label=<text> for the filter banner.
//   ?q=<text>        → seed the search box (clears any persisted search).
//   none of the above → restore the persisted search and list.
// Session state a share link carries for these pages (see buildShareUrl in common.js):
// chart settings, the boat variant, and the handicap calculator's allocated sets.
window.PF_SHARE_KEYS = ['pf.divChart.*', 'pf.ctrl.boat-variant', 'pf.allocated.handicaps'];

// The current view as URL params, read back by initFromUrlOrSession: search or filter, sort,
// the open row, ticked rows and the race / series chart's division.
window.pfShareParams = () => {
    const entity = window.PF_ENTITY || 'boats';
    const p = {};
    const f = state.filter[entity];
    if (f) {
        p[f.param] = f.value;
        p.label = f.label;
    } else {
        const q = document.getElementById('q-' + entity);
        if (q && q.value) p.q = q.value;
    }
    p.sort = state.sort[entity];
    p.dir = state.dir[entity];
    if (state.openDetail && state.openDetail.entity === entity) p.open = state.openDetail.id;
    if (state.selected[entity].size > 0) p.sel = [...state.selected[entity]].join(',');
    const divSel = document.getElementById(entity === 'races' ? 'race-division-select'
        : entity === 'series' ? 'series-division-select' : '');
    if (divSel && divSel.value && p.open) p.div = divSel.value;
    return p;
};

function initFromUrlOrSession() {
    const entity = window.PF_ENTITY || 'boats';
    const params = new URLSearchParams(location.search);

    // Share-link view: sort order, ticked rows, the open row and its chart division.
    if (params.get('sort')) state.sort[entity] = params.get('sort');
    if (params.get('dir') === 'asc' || params.get('dir') === 'desc') state.dir[entity] = params.get('dir');
    if (params.get('sel')) state.selected[entity] = new Set(params.get('sel').split(',').filter(Boolean));
    const open = params.get('open');
    if (open) {
        if (params.get('div') != null) {
            if (entity === 'races') preferredDivision = params.get('div');
            if (entity === 'series') pendingSeriesDivision = params.get('div');
        }
        // After the list has started loading, so the row stays in its sorted context.
        setTimeout(() => loadDetail(entity, open), 0);
    }

    const id = params.get('id');
    if (id) {
        // Seed search with the id so the table filters to this entity.
        state.searches[entity] = id;
        sessionStorage.setItem(SEARCH_KEY_PREFIX + entity, id);
        initEntityPage(entity);
        loadDetail(entity, id);
        return;
    }

    const FILTER_KEYS = ['designId', 'clubId', 'seriesId', 'boatId'];
    for (const key of FILTER_KEYS) {
        const v = params.get(key);
        if (v) {
            const label = params.get('label') || `${key}: ${v}`;
            state.filter[entity] = {param: key, value: v, label};
            state.searches[entity] = '';
            sessionStorage.removeItem(SEARCH_KEY_PREFIX + entity);
            initEntityPage(entity);
            return;
        }
    }

    const q = params.get('q');
    if (q != null) {
        state.searches[entity] = q;
        sessionStorage.setItem(SEARCH_KEY_PREFIX + entity, q);
    }
    initEntityPage(entity);
}

initFromUrlOrSession();

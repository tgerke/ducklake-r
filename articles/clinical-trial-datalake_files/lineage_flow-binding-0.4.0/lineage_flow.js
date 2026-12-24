var FIT_VIEW_OPTIONS = { padding: 0.2 };

HTMLWidgets.widget({
  name: 'lineage_flow',
  type: 'output',
  factory: function(el, width, height) {
    // flow is set by renderReactFlow's onInit; observer waits out hidden
    // containers before the first render; fitObserver/fitRaf re-fit the
    // mounted graph when the container's size changes; root/container
    // track the React mount so re-renders can unmount it first
    var state = {
      flow: null, observer: null, fitObserver: null, fitRaf: null,
      root: null, container: null
    };

    function render(x) {
      if (typeof window.ReactFlowBundle !== 'undefined') {
        renderReactFlow(el, x, width, height, state);
      } else {
        renderSVG(el, x, width, height);
      }
    }

    return {
      renderValue: function(x) {
        if (state.observer) {
          state.observer.disconnect();
          state.observer = null;
        }
        if (state.fitObserver) {
          state.fitObserver.disconnect();
          state.fitObserver = null;
        }
        if (state.fitRaf) {
          cancelAnimationFrame(state.fitRaf);
          state.fitRaf = null;
        }
        // Unmount the previous React tree (Shiny re-renders call
        // renderValue again) so its effects — the Escape listener — are
        // cleaned up instead of orphaned by the innerHTML wipe
        if (state.root) {
          try { state.root.unmount(); } catch (e) {}
          state.root = null;
        } else if (state.container && typeof window.ReactFlowBundle !== 'undefined' &&
                   window.ReactFlowBundle.ReactDOM.unmountComponentAtNode) {
          try {
            window.ReactFlowBundle.ReactDOM.unmountComponentAtNode(state.container);
          } catch (e) {}
        }
        state.container = null;
        state.flow = null;

        // React Flow mounted inside a hidden container (a non-active
        // reveal.js slide, a hidden tabset panel) records zero dimensions
        // and pins the viewport at minZoom, where later fitView calls
        // no-op. Wait for real dimensions before the first render.
        var hasSize = el.offsetWidth > 0 && el.offsetHeight > 0;
        if (hasSize || typeof ResizeObserver === 'undefined') {
          render(x);
          return;
        }
        var observer = new ResizeObserver(function() {
          if (el.offsetWidth > 0 && el.offsetHeight > 0) {
            observer.disconnect();
            state.observer = null;
            render(x);
          }
        });
        state.observer = observer;
        observer.observe(el);
      },
      resize: function(width, height) {
        // React Flow tracks its own wrapper size, so a container resize
        // only needs the graph re-fit into the new frame
        if (state.flow) {
          state.flow.fitView(FIT_VIEW_OPTIONS);
        }
      }
    };
  }
});

// The classifications of a column that shapes a whole table rather than
// one output column: ol_indirect_kinds in R/openlineage.R
var INDIRECT_KINDS = ['filter', 'join', 'group_by', 'sort'];

// Handles that stand for no single column: a table's header, for edges into
// the table as a whole, and the row its unchanged columns fold into. The tab
// keeps them clear of column names, and unlike NUL it is legal in the XML
// that PNG export serializes the DOM to.
var TABLE_HANDLE = '\ttable';
var FOLD_HANDLE = '\tunchanged';

function isIndirect(edge) {
  return INDIRECT_KINDS.indexOf(edge.data && edge.data.transformation) !== -1;
}

// A table's columns as text, which is what handle ids are once in the DOM.
// R sends a single name unboxed, and create_table_node() accepts numbers.
function columnsOf(node) {
  var cols = (node.data && node.data.columns) || [];
  return [].concat(cols).map(String);
}

// An empty lookup by table name. A plain object already answers to
// "constructor" and the like, which a table can be called.
function byTable() {
  return Object.create(null);
}

// The columns to fold in each table with more than `foldOver` of them: the
// ones that every direct edge passes along under the same name. A rename is
// classed identity as well, but it is worth seeing, and so is a column that
// computes another one or shapes a whole table.
function findFolds(nodes, edges, foldOver) {
  var folds = byTable();
  // R's Inf arrives as null
  if (typeof foldOver !== 'number') {
    return folds;
  }
  var arrives = {};
  var leaves = {};
  var changes = {};
  edges.forEach(function(edge) {
    var source = edge.source + '\u0000' + edge.sourceHandle;
    var target = edge.target + '\u0000' + edge.targetHandle;
    if (isIndirect(edge)) {
      changes[source] = true;
    } else if (edge.data && edge.data.transformation === 'identity' &&
               edge.sourceHandle === edge.targetHandle) {
      leaves[source] = true;
      arrives[target] = true;
    } else {
      changes[source] = true;
      changes[target] = true;
    }
  });
  nodes.forEach(function(node) {
    var columns = columnsOf(node);
    if (columns.length <= foldOver) {
      return;
    }
    // Columns start at a source table. In any other table, one that arrives
    // from nowhere was made there: n() has no source column to draw
    var passed = node.data && node.data.tableType === 'source' ? leaves : arrives;
    var unchanged = columns.filter(function(col) {
      var key = node.id + '\u0000' + col;
      return passed[key] && !changes[key];
    });
    // Folding one column would only swap its row for another
    if (unchanged.length > 1) {
      folds[node.id] = unchanged;
    }
  });
  return folds;
}

// Tables in one layer of the graph share an x and stack downward
function sameLayer(a, b) {
  return Math.abs(a.position.x - b.position.x) < SVG_NODE_W;
}

// R spaces tables for all of their rows. This closes the gaps that folding
// leaves, shrinking each layer around its middle, which is where
// layout_positions() lines the layers up.
function compactLayout(nodes, folds) {
  if (Object.keys(folds).length === 0) {
    return nodes;
  }
  return nodes.map(function(node) {
    var y = node.position.y;
    nodes.forEach(function(other) {
      if (folds[other.id] && sameLayer(node, other)) {
        var saved = SVG_ROW_H * (folds[other.id].length - 1);
        y += saved / 2 - (other.position.y < node.position.y ? saved : 0);
      }
    });
    return Object.assign({}, node, { position: { x: node.position.x, y: y } });
  });
}

// Text of a fold row. `traced` holds the folded columns a trace reaches, so
// the row can name the one it stands for.
function foldLabel(columns, traced, open) {
  var n = columns.length;
  if (open) {
    return 'Fold ' + n + ' unchanged';
  }
  if (traced.length === 0 || traced.length === n) {
    return n + ' unchanged';
  }
  return traced.length === 1
    ? traced[0] + ' + ' + (n - 1) + ' unchanged'
    : traced.length + ' of ' + n + ' unchanged';
}

// Column names for a hover card, cut off before they fill it
function listColumns(columns) {
  var max = 20;
  var names = columns.slice(0, max).join(', ');
  return columns.length > max ? names + ', and ' + (columns.length - max) + ' more' : names;
}

// Columns whose name contains the query: the whole name first, then names
// that start with it, then the rest, each from left to right and top to
// bottom. A query with a dot is looked for in table.column too, where the
// table goes by the name in its header.
function searchColumns(nodes, query) {
  var q = query.trim().toLowerCase();
  if (!q) {
    return [];
  }
  var ranked = [[], [], []];
  nodes.slice().sort(function(a, b) {
    return a.position.x - b.position.x || a.position.y - b.position.y;
  }).forEach(function(node) {
    var table = (node.data && node.data.label) || node.id;
    columnsOf(node).forEach(function(col) {
      var names = q.indexOf('.') === -1 ? [col] : [col, table + '.' + col];
      var rank = Math.min.apply(null, names.map(function(name) {
        var at = name.toLowerCase().indexOf(q);
        return at === -1 ? 3 : at > 0 ? 2 : name.length > q.length ? 1 : 0;
      }));
      if (rank < 3) {
        ranked[rank].push({ nodeId: node.id, table: table, column: col });
      }
    });
  });
  return ranked[0].concat(ranked[1], ranked[2]);
}

// The edges to draw for a graph, given the columns folded away in each
// table. Two kinds of edge share a line. R connects an indirect source to
// every output column of the table it shapes, which buries a long table in
// dashes, so those are drawn as one edge into the table's header. And edges
// between two folded rows have only those rows left to connect. `drawnAs`
// maps each lineage edge to the edge drawn for it: traces and hovers walk
// the lineage, then light up the drawing.
function buildDisplay(edges, folded) {
  folded = folded || byTable();
  var drawn = [];
  var drawnAs = {};
  var merged = {};
  var tableTargets = byTable();
  function handleFor(nodeId, column) {
    return folded[nodeId] && folded[nodeId].indexOf(column) !== -1 ? FOLD_HANDLE : column;
  }
  edges.forEach(function(edge) {
    var sourceHandle = handleFor(edge.source, edge.sourceHandle);
    var targetHandle = isIndirect(edge) ? TABLE_HANDLE : handleFor(edge.target, edge.targetHandle);
    if (sourceHandle === edge.sourceHandle && targetHandle === edge.targetHandle) {
      drawnAs[edge.id] = edge.id;
      drawn.push(edge);
      return;
    }
    var key = [edge.source, sourceHandle, edge.target, targetHandle].join('\u0000');
    var line = merged[key];
    if (!line) {
      line = merged[key] = Object.assign({}, edge, {
        sourceHandle: sourceHandle,
        targetHandle: targetHandle,
        data: Object.assign({}, edge.data, { transformations: [], columns: [] })
      });
      drawn.push(line);
    }
    if (targetHandle === TABLE_HANDLE) {
      tableTargets[edge.target] = true;
    }
    [].concat(edge.data.transformations || edge.data.transformation).forEach(function(kind) {
      if (line.data.transformations.indexOf(kind) === -1) {
        line.data.transformations.push(kind);
      }
    });
    if (line.data.columns.indexOf(edge.sourceHandle) === -1) {
      line.data.columns.push(edge.sourceHandle);
    }
    drawnAs[edge.id] = line.id;
  });
  return { edges: drawn, drawnAs: drawnAs, tableTargets: tableTargets, folded: folded };
}

// The nodes with the rows they show as their columns: a fold row first, then
// what is not folded away
function visibleRows(nodes, folds, folded) {
  return nodes.map(function(node) {
    if (!folds[node.id]) {
      return node;
    }
    var hidden = folded[node.id] || [];
    return Object.assign({}, node, {
      data: Object.assign({}, node.data, {
        columns: [FOLD_HANDLE].concat(columnsOf(node).filter(function(col) {
          return hidden.indexOf(col) === -1;
        }))
      })
    });
  });
}

// How far down each table moves to keep lines off rows they have nothing to
// do with. Rows of neighboring tables are often level, and where one line
// leaves a table on the level where another enters the next, the two read as
// one. A line must not run through the label on another either. Takes the
// rows and edges as drawn.
function rowOffsets(nodes, edges) {
  var apart = SVG_ROW_H / 4;
  var offsets = byTable();
  var byId = byTable();
  var joined = {};
  var entered = {};
  var labeled = {};
  nodes.forEach(function(node) {
    offsets[node.id] = 0;
    byId[node.id] = node;
  });
  edges.forEach(function(edge) {
    var row = edge.target + '\u0000' + edge.targetHandle;
    joined[[edge.source, edge.sourceHandle, row].join('\u0000')] = true;
    entered[row] = true;
    labeled[row] = labeled[row] || !!edge.label;
  });

  // Left to right, so the tables that a table's lines come from have moved
  nodes.slice().sort(function(a, b) {
    return a.position.x - b.position.x;
  }).forEach(function(node) {
    // Plain nodes have no rows to mistake, and tables stacked by hand can be
    // too close together to move
    if (columnsOf(node).length === 0 || nodes.some(function(other) {
      var upper = other.position.y < node.position.y ? other : node;
      var lower = upper === node ? other : node;
      return other !== node && sameLayer(other, node) &&
        lower.position.y - upper.position.y - svgNodeHeight(upper) < SVG_ROW_H;
    })) {
      return;
    }

    var arriving = {};
    edges.forEach(function(edge) {
      var source = byId[edge.source];
      var target = byId[edge.target];
      if (!source || !target || sameLayer(source, node) || source.position.x > node.position.x) {
        return;
      }
      var passes = !sameLayer(target, node) && target.position.x > node.position.x;
      if (!passes && !sameLayer(target, node)) {
        return;
      }
      var key = edge.source + '\u0000' + edge.sourceHandle;
      arriving[key] = {
        y: svgAnchorY(source, edge.sourceHandle) + offsets[source.id],
        // It runs on behind this table, so it can meet any of the rows
        passes: passes || !!(arriving[key] && arriving[key].passes)
      };
    });

    var lines = Object.keys(arriving).map(function(key) {
      return { from: key, y: arriving[key].y, passes: arriving[key].passes };
    });
    var rows = [TABLE_HANDLE].concat(columnsOf(node)).map(function(handle) {
      return { key: node.id + '\u0000' + handle, y: svgAnchorY(node, handle) };
    });
    function closeness(offset) {
      var sum = 0;
      lines.forEach(function(line) {
        rows.forEach(function(row) {
          var above = row.y + offset - line.y;
          if (Math.abs(above) < apart && (line.passes || entered[row.key]) &&
              !joined[line.from + '\u0000' + row.key]) {
            sum += apart - Math.abs(above);
          }
          if (labeled[row.key]) {
            // 11px type, centered 10px above its line (LABEL_RISE in the bundle)
            sum += Math.max(0, 6 - Math.abs(above - 10));
          }
        });
      });
      return sum;
    }
    // Half a row is clearest. Less will do where that meets other lines
    var least = closeness(0);
    [4, -3, 3, -2, 2, -1, 1].forEach(function(eighths) {
      if (least === 0) {
        return;
      }
      var offset = SVG_ROW_H * eighths / 8;
      var sum = closeness(offset);
      if (sum < least) {
        least = sum;
        offsets[node.id] = offset;
      }
    });
  });
  return offsets;
}

// Where each line turns: a "lane", as a fraction of the way from its source
// to its target. Lines into one column turn together, so they read as a
// merge. All others entering a layer get lanes of their own in the gap to
// the left of it, so they don't draw on top of each other. A line that skips
// a layer turns in that gap too, not behind the tables it passes. Takes the
// rows and edges as drawn.
function computeLaneFractions(nodes, edges) {
  // What React Flow keeps out of a gap: a table's width, its handles, and
  // 20px at either end of a line
  var taken = SVG_NODE_W + 66;
  var byId = byTable();
  nodes.forEach(function(node) { byId[node.id] = node; });

  var lanes = {};
  edges.forEach(function(edge) {
    var source = byId[edge.source];
    var target = byId[edge.target];
    if (!source || !target) {
      return;
    }
    var key = edge.target + '\u0000' + edge.targetHandle;
    var lane = lanes[key] || (lanes[key] = {
      target: target, y: svgAnchorY(target, edge.targetHandle), climb: 0, edges: []
    });
    lane.climb += svgAnchorY(source, edge.sourceHandle) - lane.y;
    lane.edges.push(edge);
  });

  var gaps = [];
  Object.keys(lanes).map(function(key) {
    return lanes[key];
  }).sort(function(a, b) {
    return a.target.position.x - b.target.position.x;
  }).forEach(function(lane) {
    var gap = gaps[gaps.length - 1];
    if (!gap || !sameLayer(gap[0].target, lane.target)) {
      gaps.push(gap = []);
    }
    gap.push(lane);
  });

  var fractions = {};
  gaps.forEach(function(gap) {
    // Left to right. Lines that run up turn first, top row first. Lines that
    // run down follow, top row last. Any other order makes lines cross that
    // keep their row order
    gap.sort(function(a, b) {
      var up = a.climb > 0;
      if (up !== b.climb > 0) {
        return up ? -1 : 1;
      }
      return up ? a.y - b.y : b.y - a.y;
    });
    // Spread across the middle of the gap, or all of it once the lanes would
    // touch; a single lane sits at 0.5, matching a plain smoothstep edge
    var spread = Math.min(1, Math.max(0.6, gap.length / 40));
    gap.forEach(function(lane, i) {
      var fraction = 0.5 + spread * ((i + 1) / (gap.length + 1) - 0.5);
      var nearest = Math.min.apply(null, nodes.map(function(node) {
        return lane.target.position.x - node.position.x;
      }).filter(function(distance) {
        return distance >= SVG_NODE_W;
      }));
      lane.edges.forEach(function(edge) {
        var distance = lane.target.position.x - byId[edge.source].position.x;
        fractions[edge.id] = distance > nearest
          ? 1 - (1 - fraction) * Math.max(0, nearest - taken) / (distance - taken)
          : fraction;
      });
    });
  });
  return fractions;
}

// Column-level adjacency in both directions, keyed like the lane table
// (nodeId NUL handle). Each step remembers the edge it rode so the cone
// can restyle exactly the traversed edges.
function buildAdjacency(edges) {
  var out = {};
  var inn = {};
  edges.forEach(function(edge) {
    var s = edge.source + '\u0000' + edge.sourceHandle;
    var t = edge.target + '\u0000' + edge.targetHandle;
    if (!out[s]) {
      out[s] = [];
    }
    out[s].push({ key: t, edgeId: edge.id });
    if (!inn[t]) {
      inn[t] = [];
    }
    inn[t].push({ key: s, edgeId: edge.id });
  });
  return { out: out, inn: inn };
}

function walkCone(adj, startKey, columnKeys, edgeIds) {
  var frontier = [startKey];
  while (frontier.length > 0) {
    var next = [];
    frontier.forEach(function(key) {
      (adj[key] || []).forEach(function(step) {
        edgeIds[step.edgeId] = true;
        if (!columnKeys[step.key]) {
          columnKeys[step.key] = true;
          next.push(step.key);
        }
      });
    });
    frontier = next;
  }
}

// The transitive upstream + downstream subgraph of one column: the same
// walk as R's bfs_reachable(), run both ways. Only traversed edges join
// the cone, so cross-links between cone members that bypass the anchor
// stay dimmed.
function computeCone(adjacency, selected) {
  var startKey = selected.nodeId + '\u0000' + selected.handleId;
  var columnKeys = {};
  columnKeys[startKey] = true;
  var edgeIds = {};
  walkCone(adjacency.out, startKey, columnKeys, edgeIds);
  walkCone(adjacency.inn, startKey, columnKeys, edgeIds);
  var nodeIds = byTable();
  Object.keys(columnKeys).forEach(function(key) {
    nodeIds[key.split('\u0000')[0]] = true;
  });
  return { columnKeys: columnKeys, edgeIds: edgeIds, nodeIds: nodeIds };
}

// Node colors are frozen into the payload by R (light values); dark mode
// remaps them at render time by tableType so the same lineage object can
// draw in either theme. Border hues stay recognizable across themes.
var DARK_NODE_PALETTES = {
  source: { bg: '#172554', border: '#60a5fa', header: '#1e40af' },
  transform: { bg: '#451a03', border: '#fbbf24', header: '#b45309' },
  target: { bg: '#022c22', border: '#34d399', header: '#047857' }
};

var THEME_COLORS = {
  light: {
    nodeBg: 'white', text: '#1f2937', rowBorder: '#e5e7eb',
    hoverBg: '#ffffff', selectedBg: '#fef3c7',
    edgeHighlight: '#f59e0b', edgeDim: '#d1d5db', edgeDimOpacity: 0.3,
    backgroundDots: '#d1d5db', exportBg: '#ffffff',
    legendBg: 'rgba(255, 255, 255, 0.92)', legendBorder: '#e5e7eb',
    legendText: '#374151'
  },
  dark: {
    nodeBg: '#1e1e1e', text: '#e5e7eb', rowBorder: '#374151',
    hoverBg: '#374151', selectedBg: '#78350f',
    edgeHighlight: '#fbbf24', edgeDim: '#4b5563', edgeDimOpacity: 0.35,
    backgroundDots: '#3f3f46', exportBg: '#141414',
    legendBg: 'rgba(30, 30, 30, 0.92)', legendBorder: '#3f3f46',
    legendText: '#d1d5db'
  }
};

function themeNodeColors(node, theme) {
  var base = (node.data && node.data.colors) || {};
  if (theme !== 'dark') {
    return base;
  }
  var typed = DARK_NODE_PALETTES[node.data && node.data.tableType];
  if (!typed) {
    // A type outside source/transform/target has no dark palette; its
    // light colors stay self-consistent (light text on light rows)
    return base;
  }
  var t = THEME_COLORS.dark;
  return Object.assign({}, base, typed, {
    nodeBg: t.nodeBg, text: t.text, rowBorder: t.rowBorder,
    hoverBg: t.hoverBg, selectedBg: t.selectedBg
  });
}

// The two R-side edge grays swap roles on a dark canvas ("fainter"
// inverts); anything else — user-styled edges — passes through untouched
function darkEdgeColor(color) {
  if (color === '#64748b') return '#94a3b8';
  if (color === '#94a3b8') return '#64748b';
  return color;
}

function themeEdge(edge, theme) {
  if (theme !== 'dark') {
    return edge;
  }
  var out = Object.assign({}, edge);
  if (edge.style && edge.style.stroke) {
    out.style = Object.assign({}, edge.style, {
      stroke: darkEdgeColor(edge.style.stroke)
    });
  }
  if (edge.labelStyle && edge.labelStyle.fill) {
    out.labelStyle = Object.assign({}, edge.labelStyle, {
      fill: darkEdgeColor(edge.labelStyle.fill)
    });
  }
  if (edge.labelBgStyle && edge.labelBgStyle.fill === '#ffffff') {
    out.labelBgStyle = Object.assign({}, edge.labelBgStyle, {
      fill: '#1e1e1e'
    });
  }
  return out;
}

// Floating card shared by the column and edge hovers. Positioned in
// container pixels; `flip` swaps it to the left of its anchor.
function hoverCard(React, themeColors, pos, children) {
  return React.createElement(
    'div',
    {
      style: {
        position: 'absolute',
        left: pos.left + 'px',
        top: pos.top + 'px',
        transform: pos.flip
          ? 'translate(-100%, -50%)'
          : 'translateY(-50%)',
        zIndex: 1100,
        pointerEvents: 'none',
        maxWidth: '260px',
        background: themeColors.legendBg,
        border: '1px solid ' + themeColors.legendBorder,
        color: themeColors.legendText,
        borderRadius: '6px',
        padding: '8px 10px',
        fontSize: '11px',
        fontFamily: 'system-ui, -apple-system, sans-serif',
        boxShadow: '0 4px 6px -1px rgba(0, 0, 0, 0.15)'
      }
    },
    children
  );
}

// Small overlay naming the node colors and edge styles in play
function legendPanel(React, Panel, theme, presentTypes, hasIndirect) {
  var t = THEME_COLORS[theme];
  var rowStyle = {
    display: 'flex',
    alignItems: 'center',
    gap: '6px',
    lineHeight: '16px'
  };
  function chipStyle(color) {
    return {
      display: 'inline-block',
      width: '10px',
      height: '10px',
      borderRadius: '3px',
      background: color,
      flex: 'none'
    };
  }
  function lineStyle(color, dashed) {
    return {
      display: 'inline-block',
      width: '16px',
      borderTop: '2px ' + (dashed ? 'dashed' : 'solid') + ' ' + color,
      flex: 'none'
    };
  }
  var labels = { source: 'Source', transform: 'Transform', target: 'Target' };
  var children = presentTypes.map(function(type) {
    var swatch = theme === 'dark'
      ? DARK_NODE_PALETTES[type].border
      : { source: '#3b82f6', transform: '#f59e0b', target: '#10b981' }[type];
    return React.createElement('div', { key: type, style: rowStyle },
      React.createElement('span', { style: chipStyle(swatch) }),
      labels[type]
    );
  });
  children.push(React.createElement('div', { key: 'direct', style: rowStyle },
    React.createElement('span', {
      style: lineStyle(theme === 'dark' ? '#94a3b8' : '#64748b', false)
    }),
    'Direct'
  ));
  if (hasIndirect) {
    children.push(React.createElement('div', { key: 'indirect', style: rowStyle },
      React.createElement('span', {
        style: lineStyle(theme === 'dark' ? '#64748b' : '#94a3b8', true)
      }),
      'Indirect'
    ));
  }
  return React.createElement(Panel, {
    position: 'top-right',
    style: {
      background: t.legendBg,
      border: '1px solid ' + t.legendBorder,
      borderRadius: '6px',
      padding: '8px 10px',
      fontSize: '11px',
      fontFamily: 'system-ui, -apple-system, sans-serif',
      color: t.legendText,
      display: 'flex',
      flexDirection: 'column',
      gap: '4px',
      margin: '10px'
    }
  }, children);
}

// Box listing the columns that match what is typed. Arrow keys move through
// the list, Enter or a click picks a column, and the box stays open for the
// next search. A component, so typing re-renders the box and not the graph.
function SearchPanel(props) {
  var React = window.ReactFlowBundle.React;
  var colors = props.themeColors;
  var queryState = React.useState('');
  var query = queryState[0];
  var setQuery = queryState[1];
  var activeState = React.useState(0);
  var active = activeState[0];
  var setActive = activeState[1];
  var input = React.useRef(null);
  var list = React.useRef(null);

  // Take the focus while open, and hand it back to the magnifier unless it
  // has moved on by then
  React.useEffect(function() {
    var opener = document.activeElement;
    input.current.focus({ preventScroll: true });
    return function() {
      if (opener && document.activeElement === document.body) {
        opener.focus({ preventScroll: true });
      }
    };
  }, []);

  var matches = searchColumns(props.nodes, query);
  var shown = matches.slice(0, 50);
  var count = '';
  if (query.trim()) {
    count = matches.length === 0 ? 'No match'
      : matches.length === 1 ? '1 match' : matches.length + ' matches';
  }
  function optionId(i) {
    return props.id + '-option-' + i;
  }
  function onKeyDown(event) {
    // While an input method composes text, its keys are for its own list.
    // Escape stops here too: every widget on the page listens for it on the
    // document, and would release its trace
    if (event.nativeEvent.isComposing) {
      event.stopPropagation();
      return;
    }
    if (event.key === 'Escape') {
      event.stopPropagation();
      props.onClose();
      return;
    }
    var step = { ArrowDown: 1, ArrowUp: shown.length - 1 }[event.key];
    if (shown.length === 0 || (step === undefined && event.key !== 'Enter')) {
      return;
    }
    event.preventDefault();
    if (event.key === 'Enter') {
      props.onPick(shown[active]);
      return;
    }
    var next = (active + step) % shown.length;
    setActive(next);
    list.current.children[next].scrollIntoView({ block: 'nearest' });
  }
  var clip = { overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' };

  return React.createElement(props.Panel, {
    position: 'top-left',
    style: {
      // Clear of the zoom controls on the left and the legend on the right;
      // in a short widget the list gives up height
      margin: '10px 0 0 52px',
      width: 'min(240px, calc(100% - 170px))',
      maxHeight: 'calc(100% - 20px)',
      display: 'flex',
      flexDirection: 'column',
      background: colors.nodeBg,
      border: '1px solid ' + colors.legendBorder,
      color: colors.legendText,
      borderRadius: '6px',
      fontSize: '12px',
      fontFamily: 'system-ui, -apple-system, sans-serif',
      boxShadow: '0 4px 6px -1px rgba(0, 0, 0, 0.15)'
    }
  },
    React.createElement('div', {
      style: { flex: 'none', display: 'flex', alignItems: 'center', gap: '6px', padding: '7px 10px' }
    },
      React.createElement('input', {
        ref: input,
        value: query,
        placeholder: 'Find a column',
        spellCheck: false,
        autoComplete: 'off',
        role: 'combobox',
        'aria-label': 'Find a column',
        'aria-expanded': shown.length > 0,
        'aria-controls': props.id,
        'aria-activedescendant': shown.length > 0 ? optionId(active) : undefined,
        onChange: function(event) {
          setQuery(event.target.value);
          setActive(0);
        },
        onKeyDown: onKeyDown,
        style: {
          flex: 1, minWidth: 0, padding: 0, border: 'none', outline: 'none',
          background: 'transparent', color: 'inherit', font: 'inherit'
        }
      }),
      React.createElement('span', {
        'aria-live': 'polite',
        style: { flex: 'none', opacity: 0.7 }
      }, count)
    ),
    shown.length > 0
      ? React.createElement('div', {
          // A new query starts at the top of its list
          key: query,
          ref: list,
          id: props.id,
          role: 'listbox',
          // Picking with the mouse leaves the focus in the box
          onMouseDown: function(event) { event.preventDefault(); },
          style: {
            maxHeight: '220px',
            overflowY: 'auto',
            padding: '4px 0',
            borderTop: '1px solid ' + colors.legendBorder
          }
        },
          shown.map(function(match, i) {
            return React.createElement('div', {
              key: match.nodeId + '\u0000' + match.column,
              id: optionId(i),
              role: 'option',
              'aria-selected': i === active,
              title: match.table + '.' + match.column,
              // Not onMouseEnter: that also fires when arrow keys scroll the
              // list under a resting pointer, and would undo the step
              onMouseMove: function() { setActive(i); },
              onClick: function() {
                setActive(i);
                props.onPick(match);
              },
              style: {
                display: 'flex',
                gap: '8px',
                padding: '4px 10px',
                cursor: 'pointer',
                background: i === active ? colors.selectedBg : 'transparent'
              }
            },
              React.createElement('span', {
                style: Object.assign({ fontWeight: 600 }, clip)
              }, match.column),
              React.createElement('span', {
                style: Object.assign({ flex: 1, minWidth: '40px', textAlign: 'right', opacity: 0.7 }, clip)
              }, match.table)
            );
          }),
          matches.length > shown.length
            ? React.createElement('div', {
                style: { padding: '4px 10px', opacity: 0.7 }
              }, (matches.length - shown.length) + ' more')
            : null
        )
      : null
  );
}

// Renders the whole graph to a PNG and hands it to the browser as a
// download. Runs outside React off the instance captured by onInit.
function exportPng(el, state, theme) {
  var B = window.ReactFlowBundle;
  if (!state.flow || !B.toPng || !B.getNodesBounds || !B.getViewportForBounds) {
    return;
  }
  var nodes = state.flow.getNodes();
  if (!nodes.length) {
    return;
  }
  var raw = B.getNodesBounds(nodes);
  var pad = 24;
  var bounds = {
    x: raw.x - pad,
    y: raw.y - pad,
    width: raw.width + 2 * pad,
    height: raw.height + 2 * pad
  };
  // 2x for crispness, capped so giant graphs stay under 4096px a side
  var scale = Math.min(2, 4096 / bounds.width, 4096 / bounds.height);
  var w = Math.round(bounds.width * scale);
  var h = Math.round(bounds.height * scale);
  // The 6th padding argument is required: omitting it yields NaNs
  var viewport = B.getViewportForBounds(bounds, w, h, scale, scale, 0);
  // Scoped to this widget: multiple widgets can render on one page, and
  // the viewport layer holds only nodes and edges, so controls, minimap,
  // legend, and the dotted background stay out of the image
  var viewportEl = el.querySelector('.react-flow__viewport');
  if (!viewportEl) {
    return;
  }
  B.toPng(viewportEl, {
    backgroundColor: THEME_COLORS[theme].exportBg,
    width: w,
    height: h,
    pixelRatio: 1,
    skipFonts: true,
    style: {
      width: w + 'px',
      height: h + 'px',
      transform: 'translate(' + viewport.x + 'px, ' + viewport.y + 'px) scale(' + viewport.zoom + ')'
    }
  }).then(function(dataUrl) {
    var link = document.createElement('a');
    link.download = 'lineage.png';
    link.href = dataUrl;
    document.body.appendChild(link);
    link.click();
    link.remove();
  }).catch(function(e) {
    console.error('lineage_flow PNG export failed:', e);
  });
}

function renderReactFlow(el, x, width, height, state) {
  var React = window.ReactFlowBundle.React;
  var ReactDOM = window.ReactFlowBundle.ReactDOM;
  var ReactFlow = window.ReactFlowBundle.ReactFlow;
  var Background = window.ReactFlowBundle.Background;
  var Controls = window.ReactFlowBundle.Controls;
  var applyNodeChanges = window.ReactFlowBundle.applyNodeChanges;
  var applyEdgeChanges = window.ReactFlowBundle.applyEdgeChanges;
  var TableNode = window.ReactFlowBundle.TableNode;
  var LineageEdge = window.ReactFlowBundle.LineageEdge;
  // Chrome that only newer bundles export; each is guarded at use so an
  // older cached bundle degrades by omission instead of crashing
  var ControlButton = window.ReactFlowBundle.ControlButton;
  var MiniMap = window.ReactFlowBundle.MiniMap;
  var Panel = window.ReactFlowBundle.Panel;
  var canExportPng = !!(ControlButton && window.ReactFlowBundle.toPng &&
    window.ReactFlowBundle.getNodesBounds && window.ReactFlowBundle.getViewportForBounds);
  // Older cached bundles don't export LineageEdge; fall back to smoothstep
  var defaultEdgeType = LineageEdge ? 'lineage' : 'smoothstep';

  var opts = x.options || {};
  var canSearch = !!(opts.searchButton !== false && ControlButton && Panel);

  el.style.width = '100%';
  // htmlwidgets sets an inline height on el; default only when embedding
  // outside that machinery leaves it unset (the factory's height is 0 for
  // a container that initialized hidden, so it can't be trusted here)
  if (!el.style.height) {
    el.style.height = height ? height + 'px' : '600px';
  }
  // Class rather than id: multiple widgets can render on one page
  el.innerHTML = '<div class="lineage-flow-container" style="width: 100%; height: 100%;"></div>';

  var container = el.querySelector('.lineage-flow-container');
  
  // Define custom node types
  var nodeTypes = {
    tableNode: TableNode
  };

  var edgeTypes = LineageEdge ? { lineage: LineageEdge } : {};

  var folds = findFolds(x.nodes || [], x.edges || [], opts.foldOver);

  var placed = compactLayout(x.nodes || [], folds);
  var offsets = rowOffsets(
    visibleRows(placed, folds, folds),
    buildDisplay(x.edges || [], folds).edges
  );

  // Ensure nodes are connectable with default styling
  var initialNodes = placed.map(function(node) {
    return Object.assign({}, node, {
      type: node.type || 'default',
      draggable: true,
      position: { x: node.position.x, y: node.position.y + offsets[node.id] }
    });
  });

  var adjacency = buildAdjacency(x.edges || []);

  // The drawing when the viewer has opened the folds of these tables
  function displayWith(opened) {
    var folded = byTable();
    Object.keys(folds).forEach(function(nodeId) {
      if (!opened[nodeId]) {
        folded[nodeId] = folds[nodeId];
      }
    });
    return buildDisplay(x.edges || [], folded);
  }

  // Column metadata for the hover tooltip, keyed by node id
  var columnMeta = {};
  (x.nodes || []).forEach(function(node) {
    columnMeta[node.id] = {
      types: (node.data && node.data.columnTypes) || {},
      labels: (node.data && node.data.columnLabels) || {}
    };
  });

  // Legend content reflects what the graph actually contains
  var presentTypes = ['source', 'transform', 'target'].filter(function(type) {
    return (x.nodes || []).some(function(node) {
      return node.data && node.data.tableType === type;
    });
  });
  var hasIndirect = (x.edges || []).some(function(edge) {
    return edge.style && edge.style.strokeDasharray;
  });

  function flowEdges(display, nodes) {
    var laneFractions = computeLaneFractions(
      visibleRows(nodes, folds, display.folded),
      display.edges
    );
    return display.edges.map(function(edge) {
      var data = Object.assign({}, edge.data);
      if (typeof data.laneFraction !== 'number' && laneFractions[edge.id] !== undefined) {
        data.laneFraction = laneFractions[edge.id];
      }
      return Object.assign({}, edge, {
        type: edge.type || defaultEdgeType,
        animated: edge.animated || false,
        data: data
      });
    });
  }

  try {
    var FlowComponent = function() {
      var useState = React.useState;
      var useCallback = React.useCallback;
      var useMemo = React.useMemo;
      var useEffect = React.useEffect;

      var nodesState = useState(initialNodes);
      var nodes = nodesState[0];
      var setNodes = nodesState[1];

      // Long tables whose fold the viewer has opened, by node id
      var openedState = useState(byTable);
      var opened = openedState[0];
      var setOpened = openedState[1];
      var display = useMemo(function() {
        return displayWith(opened);
      }, [opened]);

      var edgesState = useState(function() { return flowEdges(display, nodes); });
      var edges = edgesState[0];
      var setEdges = edgesState[1];

      // The table grows or shrinks in place, so the tables below it move by
      // the same amount. The viewport stays put, and with it the fold row
      // under the pointer.
      function toggleFold(nodeId) {
        var next = Object.assign(byTable(), opened);
        next[nodeId] = !opened[nodeId];
        var growth = SVG_ROW_H * folds[nodeId].length * (next[nodeId] ? 1 : -1);
        function grow(nds) {
          var table = nds.find(function(n) { return n.id === nodeId; });
          return nds.map(function(n) {
            if (!sameLayer(n, table) || n.position.y <= table.position.y) {
              return n;
            }
            return Object.assign({}, n, {
              position: { x: n.position.x, y: n.position.y + growth }
            });
          });
        }
        setOpened(next);
        setNodes(grow);
        setEdges(flowEdges(displayWith(next), grow(nodes)));
        // A row or an edge under the pointer may be gone now, and then
        // nothing reports that the pointer has left it
        setEdgeTip(null);
        setHoveredHandle(function(hovered) {
          var gone = hovered && hovered.nodeId === nodeId &&
            folds[nodeId].indexOf(hovered.handleId) !== -1;
          return gone ? null : hovered;
        });
      }

      // State for tracking hovered column
      var hoveredHandleState = useState(null);
      var hoveredHandle = hoveredHandleState[0];
      var setHoveredHandle = hoveredHandleState[1];

      // Clicked column whose upstream/downstream cone is isolated
      var selectedColumnState = useState(null);
      var selectedColumn = selectedColumnState[0];
      var setSelectedColumn = selectedColumnState[1];

      // Callback for when a column is hovered
      var onColumnHover = useCallback(function(nodeId, handleId) {
        if (nodeId && handleId) {
          setHoveredHandle({ nodeId: nodeId, handleId: handleId });
        } else {
          setHoveredHandle(null);
        }
      }, []);

      // Clicking a column traces its cone; clicking it again releases it
      var onColumnClick = useCallback(function(nodeId, handleId) {
        setSelectedColumn(function(prev) {
          if (prev && prev.nodeId === nodeId && prev.handleId === handleId) {
            return null;
          }
          return { nodeId: nodeId, handleId: handleId };
        });
      }, []);

      var coneInfo = useMemo(function() {
        if (!selectedColumn) {
          return null;
        }
        return computeCone(adjacency, selectedColumn);
      }, [selectedColumn]);

      // The columns folded away in a table that the trace reaches
      function tracedIn(nodeId) {
        return (display.folded[nodeId] || []).filter(function(col) {
          return coneInfo && coneInfo.columnKeys[nodeId + '\u0000' + col];
        });
      }

      // Floating tooltip with the hovered column's type and label,
      // anchored to the row's handle DOM node. It re-measures on pan and
      // zoom (moveVersion) so the card stays glued to its row; nothing
      // renders for columns with no captured metadata. On a fold row it
      // lists the columns inside.
      var tooltipState = useState(null);
      var tooltip = tooltipState[0];
      var setTooltip = tooltipState[1];
      var moveVersionState = useState(0);
      var moveVersion = moveVersionState[0];
      var setMoveVersion = moveVersionState[1];
      useEffect(function() {
        if (!hoveredHandle) {
          setTooltip(null);
          return;
        }
        var meta = columnMeta[hoveredHandle.nodeId] || {};
        var title = hoveredHandle.handleId;
        var type = (meta.types || {})[title];
        var label = (meta.labels || {})[title];
        var folded = display.folded[hoveredHandle.nodeId];
        if (folded && title === FOLD_HANDLE) {
          var traced = tracedIn(hoveredHandle.nodeId);
          title = foldLabel(folded, traced, false);
          label = listColumns(traced.length > 0 ? traced : folded);
        }
        if (!type && !label) {
          setTooltip(null);
          return;
        }
        // Attribute comparison rather than a CSS attribute selector:
        // column names can hold characters a selector would need escaped
        var handles = container.querySelectorAll('.react-flow__handle');
        var sourceHandle = null;
        var targetHandle = null;
        for (var i = 0; i < handles.length; i++) {
          var h = handles[i];
          if (h.getAttribute('data-nodeid') === hoveredHandle.nodeId &&
              h.getAttribute('data-handleid') === hoveredHandle.handleId) {
            if (h.classList.contains('source')) {
              sourceHandle = h;
            } else {
              targetHandle = h;
            }
          }
        }
        if (!sourceHandle && !targetHandle) {
          setTooltip(null);
          return;
        }
        var wrapRect = container.getBoundingClientRect();
        var rightRect = (sourceHandle || targetHandle).getBoundingClientRect();
        var left = rightRect.right - wrapRect.left + 12;
        // Flip to the row's left side when the card would leave the pane
        var flip = left + 280 > wrapRect.width;
        var leftRect = flip
          ? (targetHandle || sourceHandle).getBoundingClientRect()
          : rightRect;
        setTooltip({
          title: title,
          type: type,
          label: label,
          left: flip ? leftRect.left - wrapRect.left - 12 : left,
          top: rightRect.top + rightRect.height / 2 - wrapRect.top,
          flip: flip
        });
      }, [hoveredHandle, moveVersion, display, coneInfo]);

      // Hovered edge, anchored at the pointer. Edge labels are truncated,
      // so this card is where the full expression lives; indirect edges
      // carry no expression and name their kinds instead, and an edge
      // between fold rows names the columns it stands for.
      var edgeTipState = useState(null);
      var edgeTip = edgeTipState[0];
      var setEdgeTip = edgeTipState[1];
      var onEdgeEnter = useCallback(function(event, edge) {
        var data = edge.data || {};
        if (!data.expression && !data.transformation) {
          return;
        }
        var wrapRect = container.getBoundingClientRect();
        var x = event.clientX - wrapRect.left;
        var left = x + 14;
        // Flip to the pointer's left when the card would leave the pane
        var flip = left + 280 > wrapRect.width;
        var note = null;
        if (isIndirect(edge)) {
          note = 'Applies to the whole table';
        } else if (data.columns && data.columns.length > 1) {
          note = listColumns(data.columns);
        }
        setEdgeTip({
          expression: note ? null : data.expression,
          kinds: [].concat(data.transformations || data.transformation || 'lineage'),
          note: note,
          left: flip ? x - 14 : left,
          top: event.clientY - wrapRect.top,
          flip: flip
        });
      }, []);
      var onEdgeLeave = useCallback(function() {
        setEdgeTip(null);
      }, []);

      var searchOpenState = useState(false);
      var searchOpen = searchOpenState[0];
      var setSearchOpen = searchOpenState[1];

      // Trace a column the search found and bring it to the middle, close
      // enough to read. One that is folded away is found at its fold row
      function showColumn(match) {
        var folded = display.folded[match.nodeId] || [];
        var handleId = folded.indexOf(match.column) === -1 ? match.column : FOLD_HANDLE;
        var node = state.flow.getInternalNode(match.nodeId);
        var handle = node.internals.handleBounds.source.find(function(h) {
          return h.id === handleId;
        });
        setSelectedColumn({ nodeId: match.nodeId, handleId: match.column });
        state.flow.setCenter(
          node.internals.positionAbsolute.x + node.measured.width / 2,
          node.internals.positionAbsolute.y + handle.y + handle.height / 2,
          {
            zoom: Math.max(1, state.flow.getZoom()),
            duration: 300,
            // The default zooms out on the way, and a pick made meanwhile
            // would read that zoom and keep it
            interpolate: 'linear'
          }
        );
      }

      // Escape works from anywhere on the page. It closes the search first
      // and releases the traced cone the next time
      useEffect(function() {
        function onKeyDown(event) {
          if (event.key !== 'Escape') {
            return;
          }
          if (searchOpen) {
            setSearchOpen(false);
          } else {
            setSelectedColumn(null);
          }
        }
        document.addEventListener('keydown', onKeyDown);
        return function() {
          document.removeEventListener('keydown', onKeyDown);
        };
      }, [searchOpen]);

      // Resolved theme. "auto" tracks prefers-color-scheme live; resolving
      // it here rather than passing colorMode "system" keeps React Flow's
      // chrome and our own palette flipping in the same render
      var prefersDarkState = useState(function() {
        return !!(window.matchMedia &&
          window.matchMedia('(prefers-color-scheme: dark)').matches);
      });
      var prefersDark = prefersDarkState[0];
      var setPrefersDark = prefersDarkState[1];
      useEffect(function() {
        if (opts.theme !== 'auto' || !window.matchMedia) {
          return undefined;
        }
        var query = window.matchMedia('(prefers-color-scheme: dark)');
        function onChange(event) {
          setPrefersDark(event.matches);
        }
        if (query.addEventListener) {
          query.addEventListener('change', onChange);
          return function() { query.removeEventListener('change', onChange); };
        }
        query.addListener(onChange);
        return function() { query.removeListener(onChange); };
      }, []);
      var theme = opts.theme === 'dark' || (opts.theme === 'auto' && prefersDark)
        ? 'dark'
        : 'light';
      var themeColors = THEME_COLORS[theme];

      // Report the traced column to Shiny as input$<outputId>_selected;
      // the initial run publishes null so the input always exists
      useEffect(function() {
        if (window.Shiny && window.Shiny.setInputValue && el.id) {
          window.Shiny.setInputValue(
            el.id + '_selected',
            selectedColumn
              ? { table: selectedColumn.nodeId, column: selectedColumn.handleId }
              : null
          );
        }
      }, [selectedColumn]);

      // Update nodes to inject the callbacks, the rows to show, per-node
      // cone state, and the theme-resolved palette
      var nodesWithCallback = useMemo(function() {
        return nodes.map(function(node) {
          var folded = display.folded[node.id] || [];
          var columns = columnsOf(node).filter(function(col) {
            return folded.indexOf(col) === -1;
          });
          var dimmed = false;
          var dimmedColumns = [];
          var selected = null;
          if (coneInfo) {
            dimmed = !coneInfo.nodeIds[node.id];
            if (!dimmed) {
              dimmedColumns = columns.filter(function(col) {
                return !coneInfo.columnKeys[node.id + '\u0000' + col];
              });
            }
            if (selectedColumn && selectedColumn.nodeId === node.id) {
              selected = selectedColumn.handleId;
            }
          }
          var fold = null;
          if (folds[node.id]) {
            var open = folded.length === 0;
            var traced = tracedIn(node.id);
            fold = {
              handle: FOLD_HANDLE,
              open: open,
              label: foldLabel(folds[node.id], traced, open),
              dimmed: !!coneInfo && !dimmed && !open && traced.length === 0,
              selected: folded.indexOf(selected) !== -1,
              onToggle: function() { toggleFold(node.id); }
            };
          }
          return Object.assign({}, node, {
            data: Object.assign({}, node.data, {
              columns: columns,
              fold: fold,
              tableHandle: display.tableTargets[node.id] ? TABLE_HANDLE : null,
              colors: themeNodeColors(node, theme),
              onColumnHover: onColumnHover,
              onColumnClick: onColumnClick,
              dimmed: dimmed,
              dimmedColumns: dimmedColumns,
              selectedColumn: selected
            })
          });
        });
      }, [nodes, onColumnHover, onColumnClick, coneInfo, selectedColumn, theme, display]);

      // Edge base styles re-grounded for the resolved theme. Labels carry
      // the canvas color as a halo so they knock out the lines they cross
      // instead of punching a hole through their own edge.
      var themedEdges = useMemo(function() {
        return edges.map(function(edge) {
          var out = theme === 'dark' ? themeEdge(edge, theme) : edge;
          if (!out.label) {
            return out;
          }
          return Object.assign({}, out, {
            data: Object.assign({}, out.data, {
              labelHalo: themeColors.exportBg
            })
          });
        });
      }, [edges, theme]);

      // Update edges from the traced cone and the hovered handle. Cone
      // dimming wins: hovering never resurrects an edge outside the cone,
      // and in-cone edges stay at full strength unless hover-highlighted.
      var styledEdges = useMemo(function() {
        if (!hoveredHandle && !coneInfo) {
          return themedEdges;
        }

        var inCone = {};
        // R puts a column's label on one of the lines into it, so a label
        // stays lit while any of them does
        var litRows = {};
        if (coneInfo) {
          Object.keys(coneInfo.edgeIds).forEach(function(id) {
            inCone[display.drawnAs[id]] = true;
          });
          themedEdges.forEach(function(edge) {
            if (inCone[edge.id]) {
              litRows[edge.target + '\u0000' + edge.targetHandle] = true;
            }
          });
        }
        var hovered = {};
        if (hoveredHandle) {
          var hoveredColumns = hoveredHandle.handleId === FOLD_HANDLE
            ? folds[hoveredHandle.nodeId]
            : [hoveredHandle.handleId];
          hoveredColumns.forEach(function(col) {
            var key = hoveredHandle.nodeId + '\u0000' + col;
            (adjacency.out[key] || []).concat(adjacency.inn[key] || []).forEach(function(step) {
              hovered[display.drawnAs[step.edgeId]] = true;
            });
          });
        }

        return themedEdges.map(function(edge) {
          if (coneInfo && !inCone[edge.id]) {
            return Object.assign({}, edge, {
              animated: false,
              style: Object.assign({}, edge.style, { opacity: 0.15 }),
              labelStyle: litRows[edge.target + '\u0000' + edge.targetHandle]
                ? edge.labelStyle
                : Object.assign({}, edge.labelStyle, { opacity: 0.35 })
            });
          }

          // Merge over the edge's own style so per-edge patterns
          // (e.g. the dashes on indirect edges) survive highlighting.
          // Leave `animated` alone: it dashes solid edges, and dashes
          // mean indirect
          if (hovered[edge.id]) {
            return Object.assign({}, edge, {
              style: Object.assign({}, edge.style, {
                stroke: themeColors.edgeHighlight,
                strokeWidth: 3
              })
            });
          }
          if (coneInfo) {
            return edge;
          }
          return Object.assign({}, edge, {
            animated: false,
            style: Object.assign({}, edge.style, {
              stroke: themeColors.edgeDim,
              strokeWidth: 2,
              opacity: themeColors.edgeDimOpacity
            })
          });
        });
      }, [themedEdges, hoveredHandle, coneInfo, themeColors, display]);
      
      // Handle node changes (dragging, selecting, etc.)
      var onNodesChange = useCallback(function(changes) {
        setNodes(function(nds) {
          return applyNodeChanges(changes, nds);
        });
      }, []);
      
      // Handle edge changes (selecting, removing, etc.)
      var onEdgesChange = useCallback(function(changes) {
        setEdges(function(eds) {
          return applyEdgeChanges(changes, eds);
        });
      }, []);
      
      return React.createElement(
        ReactFlow,
        {
          nodes: nodesWithCallback,
          edges: styledEdges,
          onNodesChange: onNodesChange,
          onEdgesChange: onEdgesChange,
          nodeTypes: nodeTypes,
          edgeTypes: edgeTypes,
          onInit: function(flow) {
            state.flow = flow;
          },
          // Clicking the background releases the traced cone
          onPaneClick: function() {
            setSelectedColumn(null);
          },
          // Re-anchor the hover tooltip while panning or zooming; no-op
          // (and no re-render) when no column is hovered
          onMove: function() {
            if (hoveredHandle) {
              setMoveVersion(function(v) { return v + 1; });
            }
          },
          // Lanes follow from which way lines run, and a drag can turn that
          onNodeDragStop: function(event, node, dragged) {
            setEdges(flowEdges(display, nodes.map(function(n) {
              var moved = dragged.find(function(d) { return d.id === n.id; });
              return moved ? Object.assign({}, n, { position: moved.position }) : n;
            })));
          },
          onEdgeMouseEnter: onEdgeEnter,
          onEdgeMouseLeave: onEdgeLeave,
          fitView: true,
          fitViewOptions: FIT_VIEW_OPTIONS,
          colorMode: theme,
          minZoom: 0.1,
          maxZoom: 4,
          nodesDraggable: true,
          // A lineage diagram states provenance; viewers must not be able
          // to draw new edges into it, and Backspace on a selected node
          // must not delete it
          nodesConnectable: false,
          deleteKeyCode: null,
          elementsSelectable: true,
          snapToGrid: true,
          snapGrid: [15, 15],
          defaultEdgeOptions: {
            type: defaultEdgeType,
            animated: false,
            style: {
              stroke: theme === 'dark' ? '#94a3b8' : '#64748b',
              strokeWidth: 2
            }
          }
        },
        React.createElement(Background, {
          color: themeColors.backgroundDots,
          gap: 20,
          variant: "dots"
        }),
        React.createElement(
          Controls,
          { showInteractive: false },
          canSearch
            ? React.createElement(ControlButton, {
                onClick: function() { setSearchOpen(!searchOpen); },
                title: 'Find a column',
                'aria-label': 'Find a column',
                'aria-expanded': searchOpen
              }, React.createElement('svg', {
                width: 14, height: 14, viewBox: '0 0 24 24',
                stroke: 'currentColor', strokeWidth: 2.5, strokeLinecap: 'round',
                // React Flow's stylesheet fills the icons in its buttons
                style: { fill: 'none' }
              },
                React.createElement('circle', { key: 'lens', cx: 10.5, cy: 10.5, r: 6.5 }),
                React.createElement('path', { key: 'grip', d: 'M15.5 15.5L21 21' })
              ))
            : null,
          opts.exportButton !== false && canExportPng
            ? React.createElement(ControlButton, {
                onClick: function() { exportPng(el, state, theme); },
                title: 'Download PNG',
                'aria-label': 'Download PNG'
              }, React.createElement('svg', {
                width: 14, height: 14, viewBox: '0 0 24 24', fill: 'none',
                stroke: 'currentColor', strokeWidth: 2.5,
                strokeLinecap: 'round', strokeLinejoin: 'round'
              },
                React.createElement('path', { key: 'stem', d: 'M12 4v11' }),
                React.createElement('path', { key: 'head', d: 'M6 10l6 6 6-6' }),
                React.createElement('path', { key: 'base', d: 'M5 20h14' })
              ))
            : null
        ),
        opts.minimap && MiniMap
          ? React.createElement(MiniMap, {
              pannable: true,
              zoomable: true,
              nodeColor: function(node) {
                return (node.data && node.data.colors && node.data.colors.border) || '#3b82f6';
              },
              nodeStrokeColor: 'none'
            })
          : null,
        opts.legend !== false && Panel
          ? legendPanel(React, Panel, theme, presentTypes, hasIndirect)
          : null,
        searchOpen
          ? React.createElement(SearchPanel, {
              Panel: Panel,
              id: el.id + '-search',
              nodes: nodes,
              themeColors: themeColors,
              onPick: showColumn,
              onClose: function() { setSearchOpen(false); }
            })
          : null,
        // Rendered outside .react-flow__viewport, so it neither scales
        // with zoom nor lands in PNG exports. A hovered column wins over a
        // hovered edge, since the pointer is then over the node.
        tooltip
          ? hoverCard(React, themeColors, tooltip, [
              React.createElement('div', {
                key: 'name',
                style: { fontWeight: 600 }
              }, tooltip.title),
              tooltip.type
                ? React.createElement('div', {
                    key: 'type',
                    style: {
                      opacity: 0.75,
                      fontFamily: 'ui-monospace, SFMono-Regular, Menlo, monospace'
                    }
                  }, tooltip.type)
                : null,
              tooltip.label
                ? React.createElement('div', {
                    key: 'label',
                    style: { marginTop: '3px', lineHeight: '1.35' }
                  }, tooltip.label)
                : null
            ])
          : edgeTip
            ? hoverCard(React, themeColors, edgeTip, [
                React.createElement('div', {
                  key: 'kind',
                  style: { fontWeight: 600, textTransform: 'capitalize' }
                }, edgeTip.kinds.join(', ').replace(/_/g, ' ')),
                edgeTip.note
                  ? React.createElement('div', {
                      key: 'note',
                      style: { marginTop: '3px', lineHeight: '1.35' }
                    }, edgeTip.note)
                  : null,
                edgeTip.expression
                  ? React.createElement('div', {
                      key: 'expr',
                      style: {
                        marginTop: '3px',
                        lineHeight: '1.35',
                        wordBreak: 'break-word',
                        fontFamily: 'ui-monospace, SFMono-Regular, Menlo, monospace'
                      }
                    }, edgeTip.expression)
                  : null
              ])
            : null
      );
    };
    
    state.container = container;
    if (ReactDOM.createRoot) {
      state.root = ReactDOM.createRoot(container);
      state.root.render(React.createElement(FlowComponent));
    } else {
      ReactDOM.render(React.createElement(FlowComponent), container);
    }
    watchContainerSize(el, state);
  } catch (e) {
    console.error('React Flow rendering error:', e);
    // Fallback to SVG on error
    renderSVG(el, x, width, height);
  }
}

// React Flow computes the initial fit when it mounts, which can be while
// the embedding page is still settling its layout: the container passes
// the nonzero-size guard at an interim size, the fitted zoom clamps to
// minZoom, and nothing corrects it later because htmlwidgets' resize
// hook only hears window resizes, not element reflows. Watch the element
// itself and re-fit whenever its size changes; the observer's initial
// fire doubles as a post-layout verification of React Flow's own first
// fit. The flow instance and node measurements can lag a fire by a few
// frames, so a blocked fit retries briefly on animation frames rather
// than fitting a graph with no measured dimensions.
function watchContainerSize(el, state) {
  if (typeof ResizeObserver === 'undefined') {
    return;
  }
  var lastSize = null;
  function tryFit(retries) {
    state.fitRaf = null;
    var w = el.offsetWidth;
    var h = el.offsetHeight;
    if (w === 0 || h === 0) {
      return;
    }
    if (lastSize && lastSize.w === w && lastSize.h === h) {
      return;
    }
    var nodes = state.flow ? state.flow.getNodes() : [];
    var measured = nodes.length > 0 && nodes.every(function(node) {
      return node.measured && node.measured.width > 0;
    });
    if (!measured) {
      if (retries > 0) {
        state.fitRaf = requestAnimationFrame(function() {
          tryFit(retries - 1);
        });
      }
      return;
    }
    lastSize = { w: w, h: h };
    state.flow.fitView(FIT_VIEW_OPTIONS);
  }
  state.fitObserver = new ResizeObserver(function() {
    if (state.fitRaf) {
      cancelAnimationFrame(state.fitRaf);
    }
    tryFit(60);
  });
  state.fitObserver.observe(el);
}

// Removed manual helper functions - now using from bundle


// The SVG fallback builds markup via innerHTML, so labels must be escaped
// (the React path is safe: React escapes text content itself)
function escapeHtml(text) {
  return String(text)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

// Geometry mirrors the R-side layout model in layout_positions(): 44px
// header + 33px per column row, so edges anchor at the rows R assumed
// when it spaced the nodes. Width is TableNode's minWidth.
var SVG_NODE_W = 200;
var SVG_HEADER_H = 44;
var SVG_ROW_H = 33;

function svgNodeHeight(node) {
  return SVG_HEADER_H + SVG_ROW_H * columnsOf(node).length;
}

// Column-row anchor for an edge endpoint; header center when the handle
// isn't among the node's declared columns
function svgAnchorY(node, handle) {
  var i = columnsOf(node).indexOf(String(handle));
  if (i === -1) {
    return node.position.y + SVG_HEADER_H / 2;
  }
  return node.position.y + SVG_HEADER_H + SVG_ROW_H * i + SVG_ROW_H / 2;
}

function svgTruncate(text, max) {
  text = String(text);
  return text.length > max ? text.slice(0, max - 1) + '…' : text;
}

function renderSVG(el, x, width, height) {
  var nodes = x.nodes || [];
  var edges = x.edges || [];
  var FONT = 'font-family="system-ui, -apple-system, sans-serif"';

  // Static rendering resolves "auto" once; no live listener
  var opts = x.options || {};
  var theme = opts.theme === 'dark' || (opts.theme === 'auto' &&
    window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches)
    ? 'dark'
    : 'light';
  var dark = theme === 'dark';
  var t = THEME_COLORS[theme];

  // Drawn as the interactive widget opens: long tables folded, with the
  // fold row standing in for its columns
  var folds = findFolds(nodes, edges, opts.foldOver);
  nodes = visibleRows(compactLayout(nodes, folds), folds, folds);
  var drawnEdges = buildDisplay(edges, folds).edges;

  // Frame the drawing around the actual content
  var minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity;
  nodes.forEach(function(node) {
    minX = Math.min(minX, node.position.x);
    minY = Math.min(minY, node.position.y);
    maxX = Math.max(maxX, node.position.x + SVG_NODE_W);
    maxY = Math.max(maxY, node.position.y + svgNodeHeight(node));
  });
  if (!nodes.length) {
    minX = 0; minY = 0; maxX = 800; maxY = 200;
  }
  var pad = 20;
  var viewBox = (minX - pad) + ' ' + (minY - pad) + ' ' +
    (maxX - minX + 2 * pad) + ' ' + (maxY - minY + 2 * pad);
  var svgHeight = Math.max(200, (el.offsetHeight || height || 400) - 44);

  var html = '<svg width="100%" height="' + svgHeight + '" viewBox="' + viewBox + '" ' +
    'preserveAspectRatio="xMidYMid meet" ' +
    'style="background: ' + (dark ? '#141414' : '#fafafa') +
    '; border: 1px solid ' + (dark ? '#3f3f46' : '#e0e0e0') + '; display: block;">';

  // One arrowhead marker per distinct edge color, so arrows match lines
  var markerIds = {};
  var defs = '';
  drawnEdges.forEach(function(edge) {
    var stroke = (edge.style && edge.style.stroke) || '#64748b';
    if (dark) {
      stroke = darkEdgeColor(stroke);
    }
    if (!markerIds[stroke]) {
      var id = 'lineage-arrow-' + stroke.replace(/[^a-zA-Z0-9]/g, '');
      markerIds[stroke] = id;
      defs += '<marker id="' + id + '" markerWidth="8" markerHeight="8" ' +
        'refX="7" refY="3" orient="auto" markerUnits="userSpaceOnUse">' +
        '<polygon points="0 0, 8 3, 0 6" fill="' + escapeHtml(stroke) + '"/></marker>';
    }
  });
  html += '<defs>' + defs + '</defs>';

  // Edges under nodes, matching the React layering
  drawnEdges.forEach(function(edge) {
    var sourceNode = nodes.find(function(n) { return n.id === edge.source; });
    var targetNode = nodes.find(function(n) { return n.id === edge.target; });
    if (!sourceNode || !targetNode) {
      return;
    }

    var x1 = sourceNode.position.x + SVG_NODE_W;
    var y1 = svgAnchorY(sourceNode, edge.sourceHandle);
    var x2 = targetNode.position.x - 6;
    var y2 = svgAnchorY(targetNode, edge.targetHandle);
    var dx = Math.max(40, Math.abs(x2 - x1) * 0.4);

    var style = edge.style || {};
    var stroke = style.stroke || '#64748b';
    if (dark) {
      stroke = darkEdgeColor(stroke);
    }
    var strokeWidth = style.strokeWidth || 2;
    html += '<path d="M ' + x1 + ' ' + y1 +
      ' C ' + (x1 + dx) + ' ' + y1 + ', ' + (x2 - dx) + ' ' + y2 +
      ', ' + x2 + ' ' + y2 + '" fill="none" ' +
      'stroke="' + escapeHtml(stroke) + '" stroke-width="' + escapeHtml(strokeWidth) + '" ' +
      (style.strokeDasharray ? 'stroke-dasharray="' + escapeHtml(style.strokeDasharray) + '" ' : '') +
      'marker-end="url(#' + markerIds[stroke] + ')"/>';
  });

  nodes.forEach(function(node) {
    var nx = node.position.x;
    var ny = node.position.y;
    var columns = columnsOf(node);
    var nodeH = svgNodeHeight(node);
    var colors = themeNodeColors(node, theme);
    if (!colors.bg) {
      colors = { bg: '#f0f7ff', border: '#3b82f6', header: '#1d4ed8' };
    }
    var label = (node.data && node.data.label) ? node.data.label : node.id;

    // Body, then header (rounded top squared off below), then rows, with
    // the border stroked last so it stays crisp over the fills
    html += '<rect x="' + nx + '" y="' + (ny + SVG_HEADER_H) + '" width="' + SVG_NODE_W +
      '" height="' + (nodeH - SVG_HEADER_H) + '" fill="' + escapeHtml(colors.bg) + '"/>';
    html += '<rect x="' + nx + '" y="' + ny + '" width="' + SVG_NODE_W +
      '" height="' + SVG_HEADER_H + '" rx="8" fill="' + escapeHtml(colors.header) + '"/>';
    html += '<rect x="' + nx + '" y="' + (ny + SVG_HEADER_H / 2) + '" width="' + SVG_NODE_W +
      '" height="' + (SVG_HEADER_H / 2) + '" fill="' + escapeHtml(colors.header) + '"/>';
    html += '<text x="' + (nx + 14) + '" y="' + (ny + SVG_HEADER_H / 2) + '" ' +
      'dominant-baseline="central" ' + FONT + ' font-size="14" font-weight="600" ' +
      'fill="#ffffff">' + escapeHtml(svgTruncate(label, 22)) + '</text>';

    var rowTypes = (node.data && node.data.columnTypes) || {};
    var rowLabels = (node.data && node.data.columnLabels) || {};
    columns.forEach(function(column, i) {
      var rowY = ny + SVG_HEADER_H + SVG_ROW_H * i;
      var centerY = rowY + SVG_ROW_H / 2;
      if (i > 0) {
        html += '<line x1="' + nx + '" y1="' + rowY + '" x2="' + (nx + SVG_NODE_W) +
          '" y2="' + rowY + '" stroke="' + (colors.rowBorder || t.rowBorder) + '" stroke-width="1"/>';
      }
      // Native SVG tooltip: "column — type", the label on its own line;
      // rows without metadata get no <title> at all. A fold row can't be
      // opened here, so its tooltip names every column inside
      var tip = '';
      if (column === FOLD_HANDLE) {
        tip = folds[node.id].join(', ');
        column = foldLabel(folds[node.id], [], false);
      } else if (rowTypes[column] || rowLabels[column]) {
        tip = column + (rowTypes[column] ? ' — ' + rowTypes[column] : '');
        if (rowLabels[column]) {
          tip += '\n' + rowLabels[column];
        }
      }
      if (tip) {
        html += '<g><title>' + escapeHtml(tip) + '</title>';
      }
      html += '<text x="' + (nx + 14) + '" y="' + centerY + '" ' +
        'dominant-baseline="central" ' + FONT + ' font-size="13" font-weight="500" ' +
        'fill="' + (colors.text || t.text) + '">' + escapeHtml(svgTruncate(column, 24)) + '</text>';
      // Connection dots where the interactive handles would sit
      html += '<circle cx="' + nx + '" cy="' + centerY + '" r="4" ' +
        'fill="' + escapeHtml(colors.border) + '" stroke="' + (colors.nodeBg || 'white') + '" stroke-width="1.5"/>';
      html += '<circle cx="' + (nx + SVG_NODE_W) + '" cy="' + centerY + '" r="4" ' +
        'fill="' + escapeHtml(colors.border) + '" stroke="' + (colors.nodeBg || 'white') + '" stroke-width="1.5"/>';
      if (tip) {
        html += '</g>';
      }
    });

    html += '<rect x="' + nx + '" y="' + ny + '" width="' + SVG_NODE_W +
      '" height="' + nodeH + '" rx="8" fill="none" ' +
      'stroke="' + escapeHtml(colors.border) + '" stroke-width="2"/>';
  });

  html += '</svg>';

  html += '<div style="margin-top: 10px; padding: 8px 12px; background: ' +
    (dark ? '#27272a' : '#f0f0f0') + '; ';
  html += 'border-radius: 4px; font-size: 12px; font-family: system-ui, sans-serif; color: ' +
    (dark ? '#a1a1aa' : '#666') + ';">';
  html += 'Column lineage (static SVG) | Tables: ' + nodes.length + ' | Edges: ' + edges.length;
  html += '</div>';

  el.innerHTML = html;
}

// Hands the browser-free helpers to the Node unit tests in srcjs/tests.
// Browsers define no `module`, so this never runs in the widget.
if (typeof module !== 'undefined' && module.exports) {
  module.exports = {
    FIT_VIEW_OPTIONS: FIT_VIEW_OPTIONS,
    DARK_NODE_PALETTES: DARK_NODE_PALETTES,
    THEME_COLORS: THEME_COLORS,
    SVG_NODE_W: SVG_NODE_W,
    SVG_HEADER_H: SVG_HEADER_H,
    SVG_ROW_H: SVG_ROW_H,
    TABLE_HANDLE: TABLE_HANDLE,
    FOLD_HANDLE: FOLD_HANDLE,
    columnsOf: columnsOf,
    findFolds: findFolds,
    compactLayout: compactLayout,
    foldLabel: foldLabel,
    listColumns: listColumns,
    searchColumns: searchColumns,
    buildDisplay: buildDisplay,
    visibleRows: visibleRows,
    rowOffsets: rowOffsets,
    computeLaneFractions: computeLaneFractions,
    buildAdjacency: buildAdjacency,
    walkCone: walkCone,
    computeCone: computeCone,
    themeNodeColors: themeNodeColors,
    darkEdgeColor: darkEdgeColor,
    themeEdge: themeEdge,
    hoverCard: hoverCard,
    legendPanel: legendPanel,
    exportPng: exportPng,
    watchContainerSize: watchContainerSize,
    escapeHtml: escapeHtml,
    svgNodeHeight: svgNodeHeight,
    svgAnchorY: svgAnchorY,
    svgTruncate: svgTruncate,
    renderSVG: renderSVG
  };
}

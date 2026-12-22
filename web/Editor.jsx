import React, { useEffect, useRef } from "react";
import {
  EditorView,
  keymap,
  lineNumbers,
  highlightActiveLine,
} from "@codemirror/view";
import { EditorState, Compartment } from "@codemirror/state";
import { python } from "@codemirror/lang-python";
import { syntaxTree, bracketMatching } from "@codemirror/language";
import { linter, lintGutter } from "@codemirror/lint";
import { defaultKeymap, history, historyKeymap } from "@codemirror/commands";
import {
  autocompletion,
  closeBrackets,
  closeBracketsKeymap,
} from "@codemirror/autocomplete";
import { oneDark } from "@codemirror/theme-one-dark";

function hints(ctx, cols) {
  const word = ctx.matchBefore(/\w*/);
  if (!word || (!ctx.explicit && !word.text)) return null;
  const before = ctx.state.sliceDoc(Math.max(0, word.from - 1), word.from);
  const quoted = before === "'" || before === '"';
  const options = cols.map((c) => ({
    label: c.name,
    detail: c.type,
    type: "property",
    apply: quoted || before === "." ? c.name : `"${c.name}"`,
  }));
  if (!quoted)
    for (const name of ["events", "filter", "where", "groupBy", "count", "sum"])
      options.push({ label: name, type: "function" });
  return { from: word.from, options };
}
export default function Editor({ source, onEdit, columns, locked, editor }) {
  const host = useRef(),
    config = useRef(new Compartment()),
    latest = useRef();
  latest.current = { columns, onEdit };
  useEffect(() => {
    const view = new EditorView({
      parent: host.current,
      doc: source,
      extensions: [
        oneDark,
        python(),
        lineNumbers(),
        history(),
        highlightActiveLine(),
        bracketMatching(),
        closeBrackets(),
        EditorState.tabSize.of(4),
        EditorView.contentAttributes.of({ "aria-label": "PySpark source" }),
        config.current.of([]),
        autocompletion({
          override: [(ctx) => hints(ctx, latest.current.columns)],
        }),
        keymap.of([...closeBracketsKeymap, ...defaultKeymap, ...historyKeymap]),
        lintGutter(),
        linter((view) => {
          const errors = [];
          syntaxTree(view.state).iterate({
            enter(node) {
              if (node.type.isError)
                errors.push({
                  from: node.from,
                  to: node.to,
                  severity: "error",
                  message: "Check Python syntax here.",
                });
            },
          });
          return errors;
        }),
        EditorView.updateListener.of((update) => {
          if (update.docChanged)
            latest.current.onEdit(update.state.doc.toString());
        }),
      ],
    });
    editor.current = view;
    return () => {
      editor.current = null;
      view.destroy();
    };
  }, []);
  useEffect(() => {
    editor.current.dispatch({
      effects: config.current.reconfigure([
        EditorState.readOnly.of(locked),
        EditorView.editable.of(!locked),
      ]),
    });
  }, [locked]);
  return <div className="codeHost" ref={host} />;
}

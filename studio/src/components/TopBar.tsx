import { useRef } from "react";
import {
  ArrowsInSimple,
  ArrowsOutSimple,
  Play,
  Stack,
  Stop,
  UsersThree,
} from "@phosphor-icons/react";
import type { PresetItem, StrategyName } from "../types";
import { TeamModal, type TeamModalHandle } from "./TeamModal";

interface TopBarProps {
  presets: PresetItem[];
  selectedPresetId: string;
  onSelectPreset: (id: string) => void;
  workers: number;
  onChangeWorkers: (w: number) => void;
  strategy: StrategyName;
  onChangeStrategy: (s: StrategyName) => void;
  onRun: () => void;
  onRunConcurrent: () => void;
  onCancel: () => void;
  isRunning: boolean;
  focusMode: boolean;
  onToggleFocusMode: () => void;
}

export function TopBar({
  presets,
  selectedPresetId,
  onSelectPreset,
  workers,
  onChangeWorkers,
  strategy,
  onChangeStrategy,
  onRun,
  onRunConcurrent,
  onCancel,
  isRunning,
  focusMode,
  onToggleFocusMode,
}: TopBarProps) {
  const teamModalRef = useRef<TeamModalHandle>(null);

  return (
    <>
      <div className="brand-ribbon" aria-hidden="true">
        <div className="brand-ribbon-ufar-blue" />
        <div className="brand-ribbon-ufar-orange" />
        <div className="brand-ribbon-ut-terra" />
        <div className="brand-ribbon-ut-maroon" />
      </div>

      <header className="topbar" role="banner">
        <div className="topbar-brand">
          <div className="logo-lockup">
            <img
              className="brand-logo"
              src="/static/assets/ufar-logo.png"
              alt="UFAR Universite Francaise en Armenie"
            />
            <span className="brand-sep" aria-hidden="true" />
            <img
              className="brand-logo"
              src="/static/assets/utoulouse-logo.png"
              alt="Universite de Toulouse"
            />
          </div>
          <div className="studio-title-wrap">
            <h1 className="studio-title">dagx Studio</h1>
            <button
              type="button"
              className="studio-badge studio-badge-btn"
              aria-haspopup="dialog"
              title="View project team"
              onClick={() => teamModalRef.current?.open()}
            >
              <UsersThree size={12} weight="bold" aria-hidden="true" />
              IMA5 · MDCD
            </button>
          </div>
        </div>

        <div className="topbar-toolbar" role="toolbar" aria-label="Execution controls">
          <div className="tb-pill-group" role="group" aria-label="Quick demo presets">
            <label className="tb-label" htmlFor="preset-select">
              Scenario
            </label>
            <select
              id="preset-select"
              className="ui-select ui-select-preset"
              value={selectedPresetId}
              onChange={(e) => onSelectPreset(e.target.value)}
            >
              {presets.map((p) => (
                <option key={p.id} value={p.id}>
                  {p.title}
                </option>
              ))}
            </select>
          </div>

          <div className="tb-pill-group" role="group" aria-label="Pool configuration">
            <label className="tb-label" htmlFor="workers-select">
              Workers
            </label>
            <select
              id="workers-select"
              className="ui-select ui-select-compact tabular"
              value={workers}
              onChange={(e) => onChangeWorkers(Number(e.target.value))}
            >
              <option value={1}>1</option>
              <option value={2}>2</option>
              <option value={4}>4</option>
              <option value={8}>8</option>
            </select>

            <label className="tb-label" htmlFor="strategy-select">
              Policy
            </label>
            <select
              id="strategy-select"
              className="ui-select ui-select-compact"
              value={strategy}
              onChange={(e) => onChangeStrategy(e.target.value as StrategyName)}
            >
              <option value="fair">Fair</option>
              <option value="fifo">FIFO</option>
              <option value="longest_path">Longest Path</option>
            </select>
          </div>

          <span className="tb-sep" role="separator" aria-orientation="vertical" />

          <div className="tb-group" role="group" aria-label="Run actions">
            <button type="button" className="btn btn-primary" onClick={onRun}>
              <Play size={14} weight="fill" aria-hidden="true" />
              Run Pipeline
            </button>
            <button
              type="button"
              className="btn btn-warm"
              onClick={onRunConcurrent}
              title="Submit two concurrent graphs onto the shared worker pool"
            >
              <Stack size={14} aria-hidden="true" />
              2x Concurrent
            </button>
            <button
              type="button"
              className="btn btn-danger"
              aria-disabled={!isRunning}
              onClick={() => isRunning && onCancel()}
              title={isRunning ? "Cancel active run" : "No running pipeline to cancel"}
            >
              <Stop size={14} weight="fill" aria-hidden="true" />
              Cancel
            </button>
          </div>

          <span className="tb-sep" role="separator" aria-orientation="vertical" />

          <button
            type="button"
            className="btn btn-ghost btn-icon"
            aria-label={focusMode ? "Exit canvas focus mode" : "Focus canvas mode"}
            aria-pressed={focusMode}
            onClick={onToggleFocusMode}
            title={focusMode ? "Restore panels (F)" : "Focus canvas for presentation (F)"}
          >
            {focusMode ? (
              <ArrowsInSimple size={16} aria-hidden="true" />
            ) : (
              <ArrowsOutSimple size={16} aria-hidden="true" />
            )}
          </button>
        </div>
      </header>
      <TeamModal ref={teamModalRef} />
    </>
  );
}

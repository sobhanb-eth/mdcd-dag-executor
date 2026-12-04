import { forwardRef, useEffect, useId, useImperativeHandle, useRef } from "react";
import { ArrowUpRight, X } from "@phosphor-icons/react";

export interface TeamModalHandle {
  open: () => void;
}

interface TeamMember {
  name: string;
  handle: string;
  url: string;
  initials: string;
  tone: "ufar-blue" | "ufar-orange" | "ut-terra" | "ut-maroon";
}

const TEAM_MEMBERS: readonly TeamMember[] = [
  {
    name: "Sobhan Bahrami",
    handle: "@sobhanb-eth",
    url: "https://github.com/sobhanb-eth",
    initials: "SB",
    tone: "ufar-blue",
  },
  {
    name: "Arman Gevorgyan",
    handle: "@Arman20004",
    url: "https://github.com/Arman20004",
    initials: "AG",
    tone: "ufar-orange",
  },
  {
    name: "Metaksya Shahbazyan",
    handle: "@Metaksya",
    url: "https://github.com/Metaksya",
    initials: "MS",
    tone: "ut-terra",
  },
  {
    name: "Luiza Mkrtchyan",
    handle: "@LuizaMkrtchyan",
    url: "https://github.com/LuizaMkrtchyan",
    initials: "LM",
    tone: "ut-maroon",
  },
];

let supportsDisplayTransition: boolean | undefined;

function canTransitionDisplay(): boolean {
  if (supportsDisplayTransition !== undefined) return supportsDisplayTransition;
  if (!window.CSS?.supports?.("transition-behavior", "allow-discrete") || !document.body) {
    return false;
  }
  const probe = document.createElement("div");
  probe.style.cssText = "transition: display 1s allow-discrete !important; display: block;";
  document.body.appendChild(probe);
  getComputedStyle(probe).display;
  probe.style.display = "none";
  supportsDisplayTransition = getComputedStyle(probe).display === "block";
  probe.remove();
  return supportsDisplayTransition;
}

function supportsTopLayerExit(): boolean {
  return Boolean(window.CSS?.supports?.("overlay", "auto") && canTransitionDisplay());
}

async function closeTopLayer(dialog: HTMLDialogElement | null): Promise<void> {
  if (!dialog || !dialog.open) return;
  if (!supportsTopLayerExit()) {
    dialog.setAttribute("data-closing", "");
    const animations = dialog.getAnimations({ subtree: true });
    if (animations.length > 0) {
      await Promise.race([
        Promise.allSettled(animations.map((a) => a.finished)),
        new Promise((resolve) => window.setTimeout(resolve, 2000)),
      ]);
    }
    if (!dialog.hasAttribute("data-closing")) return;
    dialog.removeAttribute("data-closing");
  }
  dialog.close();
}

export const TeamModal = forwardRef<TeamModalHandle>(function TeamModal(_props, ref) {
  const dialogRef = useRef<HTMLDialogElement>(null);
  const titleId = useId();

  useImperativeHandle(ref, () => ({
    open() {
      const dialog = dialogRef.current;
      if (!dialog) return;
      dialog.removeAttribute("data-closing");
      if (!dialog.open) {
        dialog.showModal();
      }
    },
  }));

  useEffect(() => {
    const dialog = dialogRef.current;
    if (!dialog) return;

    const handleClose = () => {
      dialog.removeAttribute("data-closing");
      dialog.returnValue = "";
    };

    const handleCancel = (event: Event) => {
      if (!supportsTopLayerExit()) {
        event.preventDefault();
        void closeTopLayer(dialog);
      }
    };

    dialog.addEventListener("close", handleClose);
    dialog.addEventListener("cancel", handleCancel);

    let removeFallback: (() => void) | undefined;
    if (!("closedBy" in HTMLDialogElement.prototype)) {
      const isOutside = (e: PointerEvent) => {
        const rect = dialog.getBoundingClientRect();
        return (
          e.clientX < rect.left ||
          e.clientX > rect.right ||
          e.clientY < rect.top ||
          e.clientY > rect.bottom
        );
      };
      let pressedOutside = false;
      const onPointerDown = (e: PointerEvent) => {
        pressedOutside = isOutside(e);
      };
      const onPointerUp = (e: PointerEvent) => {
        if (pressedOutside && isOutside(e)) {
          void closeTopLayer(dialog);
        }
        pressedOutside = false;
      };
      dialog.addEventListener("pointerdown", onPointerDown);
      dialog.addEventListener("pointerup", onPointerUp);
      removeFallback = () => {
        dialog.removeEventListener("pointerdown", onPointerDown);
        dialog.removeEventListener("pointerup", onPointerUp);
      };
    }

    return () => {
      dialog.removeEventListener("close", handleClose);
      dialog.removeEventListener("cancel", handleCancel);
      removeFallback?.();
    };
  }, []);

  return (
    <dialog
      ref={dialogRef}
      className="team-dialog"
      aria-labelledby={titleId}
      {...({ closedby: "any" } as Record<string, string>)}
    >
      <div className="brand-ribbon" aria-hidden="true">
        <div className="brand-ribbon-ufar-blue" />
        <div className="brand-ribbon-ufar-orange" />
        <div className="brand-ribbon-ut-terra" />
        <div className="brand-ribbon-ut-maroon" />
      </div>

      <div className="team-dialog-header">
        <div className="team-dialog-brand">
          <div className="logo-lockup">
            <img
              className="brand-logo team-dialog-logo"
              src="/static/assets/ufar-logo.png"
              alt="UFAR Universite Francaise en Armenie"
            />
            <span className="brand-sep" aria-hidden="true" />
            <img
              className="brand-logo team-dialog-logo"
              src="/static/assets/utoulouse-logo.png"
              alt="Universite de Toulouse"
            />
          </div>
          <h1 id={titleId} className="team-dialog-title">
            Project Team
          </h1>
        </div>

        <button
          type="button"
          className="btn btn-sm btn-ghost btn-icon"
          aria-label="Close team dialog"
          onClick={() => void closeTopLayer(dialogRef.current)}
        >
          <X size={15} aria-hidden="true" />
        </button>
      </div>

      <div className="team-dialog-body">
        <div className="team-dialog-meta">
          <span className="team-dialog-course">
            Modeling, Design and Collaborative Development · IMA5
          </span>
          <span className="team-dialog-sub">
            UFAR x Universite de Toulouse · Instructor: Ghevond Gevorgyan
          </span>
        </div>

        <ul className="team-member-grid" aria-label="Developers">
          {TEAM_MEMBERS.map((member) => (
            <li key={member.handle} className="team-member-card">
              <span className={`team-avatar tone-${member.tone}`} aria-hidden="true">
                {member.initials}
              </span>
              <div className="team-member-info">
                <span className="team-member-name">{member.name}</span>
                <a
                  className="team-member-handle mono"
                  href={member.url}
                  target="_blank"
                  rel="noreferrer"
                >
                  {member.handle}
                  <ArrowUpRight size={11} aria-hidden="true" />
                </a>
              </div>
            </li>
          ))}
        </ul>
      </div>

      <form
        method="dialog"
        className="team-dialog-footer"
        onSubmit={(event) => {
          if (!supportsTopLayerExit()) {
            event.preventDefault();
            void closeTopLayer(dialogRef.current);
          }
        }}
      >
        <span className="team-dialog-foot-note mono">dagx · DAG Task Executor</span>
        <button type="submit" value="close" className="btn btn-primary" autoFocus>
          Close
        </button>
      </form>
    </dialog>
  );
});

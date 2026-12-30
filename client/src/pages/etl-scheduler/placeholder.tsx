import { Alert } from "antd";
import { Link } from "react-router-dom";
import { all_routes } from "../../feature-module/router/all_routes";
import EtlShell, { PhaseTag } from "./etl-shell";
import { ETL_PHASES, etlModule } from "./modules";

// Placeholder for an ETL module that is not built yet. It says so plainly and lists what is planned.
export default function EtlPlaceholder({ moduleKey }: { moduleKey: string }) {
  const m = etlModule(moduleKey);
  return (
    <EtlShell title={m.title} badge={<PhaseTag status={m.status} phase={m.phase} />}>
      <Alert
        className="mb-3"
        type="info"
        showIcon
        message="This page is a placeholder"
        description={`${m.title} is planned for Phase ${m.phase} (${ETL_PHASES[m.phase]}). Nothing on this page works yet.`}
      />
      <div className="etl-card p-4">
        <div className="flex items-start gap-3">
          <i aria-hidden="true" className={`ti ti-${m.icon} text-theme-primary`} style={{ fontSize: 28 }} />
          <div>
            <h2 className="text-base font-semibold mb-1">{m.title}</h2>
            <p className="text-gray-600 mb-3">{m.summary}</p>
            <h3 className="etl-section-title">Planned</h3>
            <ul className="list-disc ps-4 mb-3">
              {m.planned.map((item) => <li key={item} className="mb-1">{item}</li>)}
            </ul>
            <Link to={all_routes.etlOverview}>See all ETL modules on the Overview</Link>
          </div>
        </div>
      </div>
    </EtlShell>
  );
}

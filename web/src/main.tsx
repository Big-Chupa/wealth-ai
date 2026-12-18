import { createRoot } from 'react-dom/client';
import { DashboardScreen } from './screens/DashboardScreen';
import './dashboard.css';

const root = document.getElementById('root');
if (!root) throw new Error('Dashboard root element is missing.');
createRoot(root).render(<DashboardScreen />);

import {createRoot} from 'react-dom/client';
import App from './App';
import HubHome, { isHubHome, hubBoot } from './components/HubHome';
import './index.css';
import { ppTrackStart } from './pptrack';

const mount = (el: any) => createRoot(document.getElementById('root')!).render(el);
if (isHubHome()) mount(<HubHome />);
else hubBoot().then((b) => {
  (window as any).__PP_HUB = b.sub ? { sub: b.sub, base: b.base } : undefined;
  mount(b.at === 'root' ? <HubHome base={b.base} /> : <App />);
});
ppTrackStart();

const { threads } = require('btch-downloader');
const url = process.argv[2];
if (!/^https:\/\/www\.threads\.(com|net)\/(?:@[\w.]+\/post|t|post)\/[\w-]+$/.test(url)) process.exit(2);
function link(item) {
  if (typeof item === 'string') return item;
  if (Array.isArray(item)) return item.map(link).find(Boolean);
  return item?.url || item?.src;
}
threads(url).then(({status, result}) => {
  if (!status || !result || result.status === false) process.exit(1);
  const entries = [result, result.data, result.result, ...(Array.isArray(result) ? result : [])].filter(Boolean);
  const find = kind => entries.map(e => link(e[kind]) || link(e[kind+'_url']) ||
    link(e[kind+'s']) || (e.type === kind ? link(e) : undefined)).find(Boolean);
  const video = find('video'), image = find('image');
  console.log(JSON.stringify({type: video ? 'video' : result.type || 'image', image, video}));
}).catch(() => process.exit(1));

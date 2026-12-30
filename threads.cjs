const { threads } = require('btch-downloader');
const url = process.argv[2];
if (!/^https:\/\/www\.threads\.(com|net)\/(?:@[\w.]+\/post|t|post)\/[\w-]+$/.test(url)) process.exit(2);
threads(url).then(({status, result}) => {
  if (!status || !result || result.status === false) process.exit(1);
  const {type, image, video} = result;
  console.log(JSON.stringify({type, image, video}));
}).catch(() => process.exit(1));

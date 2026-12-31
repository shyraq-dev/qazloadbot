const {gdrive, pinterest} = require('btch-downloader');
const [kind, link] = process.argv.slice(2);
const host = new URL(link).origin;
const drive = kind === 'gdrive' && host === 'https://drive.google.com';
const pin = kind === 'pinterest' && ['https://www.pinterest.com','https://pin.it'].includes(host);
if (!drive && !pin) process.exit(2);
(drive ? gdrive : pinterest)(link).then(data => {
  if (!data.status) process.exit(1);
  process.stdout.write(JSON.stringify(data.result) + '\n');
}).catch(() => process.exit(1));

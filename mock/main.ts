import { startMock } from './tradecore.ts';

const mock = await startMock({ port: Number(process.env.MOCK_PORT ?? 4010) });
console.log(`mock TradeCore listening on ${mock.url}`);

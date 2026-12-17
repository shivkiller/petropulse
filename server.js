
// PetroPulse Express + MySQL backend
// Recommended deployment: Render (backend) + Vercel (frontend).
// Keep secrets in Render Environment Variables, never in Git.

require('dotenv').config();
const express = require('express');
const path = require('path');
const crypto = require('crypto');
const mysql = require('mysql2/promise');

const app = express();
const PORT = Number(process.env.PORT || 3000);
const POLL_MS = Math.max(2000, Number(process.env.POLL_MS || 5000));
const DB_NAME = process.env.DB_NAME || 'petrol_pump_management';
const SESSION_MS = 8 * 60 * 60 * 1000;
const ADMIN_USER = process.env.ADMIN_USER || 'admin';
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || '';

if (!ADMIN_PASSWORD) {
  console.warn('WARNING: ADMIN_PASSWORD is not set.');
}

const pool = mysql.createPool({
  host: process.env.DB_HOST || '127.0.0.1',
  port: Number(process.env.DB_PORT || 3306),
  user: process.env.DB_USER || 'root',
  password: process.env.DB_PASSWORD || '',
  database: DB_NAME,
  waitForConnections: true,
  connectionLimit: Number(process.env.DB_CONNECTION_LIMIT || 5),
  queueLimit: 0,
  connectTimeout: 10000,
  enableKeepAlive: true,
  dateStrings: true,
  decimalNumbers: true,
  ...(process.env.DB_SSL === 'true'
    ? { ssl: { rejectUnauthorized: true } }
    : {})
});

app.set('trust proxy', 1);
app.use(express.json({ limit: '32kb' }));

const allowedOrigins = (
  process.env.CORS_ORIGINS ||
  process.env.FRONTEND_ORIGIN ||
  ''
).split(',').map(value => value.trim()).filter(Boolean);

app.use((req, res, next) => {
  const origin = req.headers.origin;

  if (origin && allowedOrigins.includes(origin)) {
    res.setHeader('Access-Control-Allow-Origin', origin);
    res.setHeader('Vary', 'Origin');
    res.setHeader('Access-Control-Allow-Credentials', 'true');
    res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  }

  if (req.method === 'OPTIONS') {
    return res.sendStatus(204);
  }

  next();
});

const c = (key, label, type = 'text') => ({
  key, label, type
});

const TABLES = {
  branches: {
    label: 'Branches',
    group: 'Setup',
    pk: 'branch_id',
    sql: `SELECT branch_id, branch_name, address, city, state, contact_number
          FROM branches ORDER BY branch_id`,
    cols: [
      c('branch_id', 'ID', 'int'),
      c('branch_name', 'Branch'),
      c('address', 'Address'),
      c('city', 'City'),
      c('state', 'State'),
      c('contact_number', 'Contact')
    ]
  },

  fuel_types: {
    label: 'Fuel types',
    group: 'Setup',
    pk: 'fuel_type_id',
    sql: `SELECT fuel_type_id, fuel_name, description
          FROM fuel_types ORDER BY fuel_type_id`,
    cols: [
      c('fuel_type_id', 'ID', 'int'),
      c('fuel_name', 'Fuel', 'fuel'),
      c('description', 'Description')
    ]
  },

  fuel_sales: {
    label: 'Sales',
    group: 'Sales',
    pk: 'sale_id',
    order: 'desc',
    sql: `SELECT s.sale_id, s.branch_id, b.branch_name,
                 c.customer_name, e.employee_name,
                 p.pump_number, s.shift_id, s.sale_date,
                 s.total_amount
          FROM fuel_sales s
          JOIN branches b ON b.branch_id = s.branch_id
          JOIN fuel_pumps p ON p.pump_id = s.pump_id
          LEFT JOIN customers c ON c.customer_id = s.customer_id
          LEFT JOIN employees e ON e.employee_id = s.employee_id
          ORDER BY s.sale_id DESC`,
    cols: [
      c('sale_id', 'Sale', 'int'),
      c('branch_name', 'Branch'),
      c('sale_date', 'Date and time', 'datetime'),
      c('customer_name', 'Customer'),
      c('employee_name', 'Attendant'),
      c('pump_number', 'Pump'),
      c('shift_id', 'Shift', 'int'),
      c('total_amount', 'Amount', 'money')
    ]
  },

  sale_details: {
    label: 'Sale items',
    group: 'Sales',
    pk: 'sale_detail_id',
    order: 'desc',
    sql: `SELECT sd.sale_detail_id, fs.branch_id, sd.sale_id,
                 ft.fuel_name, sd.quantity, sd.unit_price,
                 sd.total_price
          FROM sale_details sd
          JOIN fuel_sales fs ON fs.sale_id = sd.sale_id
          JOIN fuel_types ft ON ft.fuel_type_id = sd.fuel_type_id
          ORDER BY sd.sale_detail_id DESC`,
    cols: [
      c('sale_detail_id', 'ID', 'int'),
      c('sale_id', 'Sale', 'int'),
      c('fuel_name', 'Fuel', 'fuel'),
      c('quantity', 'Quantity', 'qty'),
      c('unit_price', 'Unit price', 'money'),
      c('total_price', 'Total', 'money')
    ]
  },

  payments: {
    label: 'Payments',
    group: 'Sales',
    pk: 'payment_id',
    order: 'desc',
    sql: `SELECT p.payment_id, fs.branch_id, p.sale_id,
                 p.payment_method, p.amount, p.payment_date,
                 p.transaction_reference
          FROM payments p
          JOIN fuel_sales fs ON fs.sale_id = p.sale_id
          ORDER BY p.payment_id DESC`,
    cols: [
      c('payment_id', 'Payment', 'int'),
      c('sale_id', 'Sale', 'int'),
      c('payment_method', 'Method'),
      c('amount', 'Amount', 'money'),
      c('payment_date', 'Paid at', 'datetime'),
      c('transaction_reference', 'Reference')
    ]
  },

  fuel_tanks: {
    label: 'Tanks',
    group: 'Stock',
    pk: 'tank_id',
    sql: `SELECT t.tank_id, t.branch_id, b.branch_name,
                 t.tank_number, ft.fuel_name, t.capacity,
                 t.current_stock,
                 ROUND(t.current_stock / NULLIF(t.capacity, 0) * 100, 1) AS fill_pct
          FROM fuel_tanks t
          JOIN branches b ON b.branch_id = t.branch_id
          JOIN fuel_types ft ON ft.fuel_type_id = t.fuel_type_id
          ORDER BY t.tank_id`,
    cols: [
      c('tank_id', 'ID', 'int'),
      c('branch_name', 'Branch'),
      c('tank_number', 'Tank'),
      c('fuel_name', 'Fuel', 'fuel'),
      c('capacity', 'Capacity', 'qty'),
      c('current_stock', 'In stock', 'qty'),
      c('fill_pct', 'Level', 'pct')
    ]
  },

  fuel_pumps: {
    label: 'Pumps',
    group: 'Stock',
    pk: 'pump_id',
    sql: `SELECT p.pump_id, p.branch_id, b.branch_name,
                 p.pump_number, t.tank_number,
                 ft.fuel_name, p.pump_status
          FROM fuel_pumps p
          JOIN branches b ON b.branch_id = p.branch_id
          JOIN fuel_tanks t ON t.tank_id = p.tank_id
          JOIN fuel_types ft ON ft.fuel_type_id = t.fuel_type_id
          ORDER BY p.pump_id`,
    cols: [
      c('pump_id', 'ID', 'int'),
      c('branch_name', 'Branch'),
      c('pump_number', 'Pump'),
      c('tank_number', 'Tank'),
      c('fuel_name', 'Fuel', 'fuel'),
      c('pump_status', 'Status', 'badge')
    ]
  },

  fuel_purchases: {
    label: 'Purchases',
    group: 'Stock',
    pk: 'purchase_id',
    order: 'desc',
    sql: `SELECT fp.purchase_id, fp.branch_id, b.branch_name,
                 s.supplier_name, e.employee_name,
                 fp.purchase_date, fp.invoice_number,
                 fp.total_amount
          FROM fuel_purchases fp
          JOIN branches b ON b.branch_id = fp.branch_id
          JOIN suppliers s ON s.supplier_id = fp.supplier_id
          LEFT JOIN employees e ON e.employee_id = fp.employee_id
          ORDER BY fp.purchase_id DESC`,
    cols: [
      c('purchase_id', 'Purchase', 'int'),
      c('branch_name', 'Branch'),
      c('supplier_name', 'Supplier'),
      c('employee_name', 'Received by'),
      c('purchase_date', 'Date', 'date'),
      c('invoice_number', 'Invoice'),
      c('total_amount', 'Amount', 'money')
    ]
  },

  purchase_details: {
    label: 'Purchase items',
    group: 'Stock',
    pk: 'purchase_detail_id',
    order: 'desc',
    sql: `SELECT pd.purchase_detail_id, fp.branch_id,
                 pd.purchase_id, fp.invoice_number,
                 ft.fuel_name, t.tank_number, pd.quantity,
                 pd.unit_price, pd.total_price
          FROM purchase_details pd
          JOIN fuel_purchases fp ON fp.purchase_id = pd.purchase_id
          JOIN fuel_types ft ON ft.fuel_type_id = pd.fuel_type_id
          JOIN fuel_tanks t ON t.tank_id = pd.tank_id
          ORDER BY pd.purchase_detail_id DESC`,
    cols: [
      c('purchase_detail_id', 'ID', 'int'),
      c('invoice_number', 'Invoice'),
      c('fuel_name', 'Fuel', 'fuel'),
      c('tank_number', 'Tank'),
      c('quantity', 'Quantity', 'qty'),
      c('unit_price', 'Unit price', 'money'),
      c('total_price', 'Total', 'money')
    ]
  },

  suppliers: {
    label: 'Suppliers',
    group: 'Stock',
    pk: 'supplier_id',
    sql: `SELECT supplier_id, supplier_name, contact_person,
                 phone, email, address
          FROM suppliers ORDER BY supplier_id`,
    cols: [
      c('supplier_id', 'ID', 'int'),
      c('supplier_name', 'Supplier'),
      c('contact_person', 'Contact person'),
      c('phone', 'Phone'),
      c('email', 'Email'),
      c('address', 'Address')
    ]
  },

  employees: {
    label: 'Employees',
    group: 'People',
    pk: 'employee_id',
    sql: `SELECT e.employee_id, e.branch_id, b.branch_name,
                 e.employee_name, e.designation, e.phone,
                 e.email, e.salary, e.hire_date
          FROM employees e
          JOIN branches b ON b.branch_id = e.branch_id
          ORDER BY e.employee_id`,
    cols: [
      c('employee_id', 'ID', 'int'),
      c('employee_name', 'Name'),
      c('designation', 'Role'),
      c('branch_name', 'Branch'),
      c('phone', 'Phone'),
      c('email', 'Email'),
      c('salary', 'Salary', 'money'),
      c('hire_date', 'Hired', 'date')
    ]
  },

  shifts: {
    label: 'Shifts',
    group: 'People',
    pk: 'shift_id',
    order: 'desc',
    sql: `SELECT s.shift_id, s.branch_id, b.branch_name,
                 e.employee_name, e.designation,
                 s.shift_date, s.start_time, s.end_time
          FROM shifts s
          JOIN branches b ON b.branch_id = s.branch_id
          JOIN employees e ON e.employee_id = s.employee_id
          ORDER BY s.shift_id DESC`,
    cols: [
      c('shift_id', 'Shift', 'int'),
      c('branch_name', 'Branch'),
      c('employee_name', 'Employee'),
      c('designation', 'Role'),
      c('shift_date', 'Date', 'date'),
      c('start_time', 'Starts', 'time'),
      c('end_time', 'Ends', 'time')
    ]
  },

  customers: {
    label: 'Customers',
    group: 'People',
    pk: 'customer_id',
    sql: `SELECT customer_id, customer_name, phone, email, address
          FROM customers ORDER BY customer_id`,
    cols: [
      c('customer_id', 'ID', 'int'),
      c('customer_name', 'Name'),
      c('phone', 'Phone'),
      c('email', 'Email'),
      c('address', 'Address')
    ]
  },

  expenses: {
    label: 'Expenses',
    group: 'Money',
    pk: 'expense_id',
    order: 'desc',
    sql: `SELECT x.expense_id, x.branch_id, b.branch_name,
                 e.employee_name, x.expense_category,
                 x.amount, x.expense_date, x.description
          FROM expenses x
          JOIN branches b ON b.branch_id = x.branch_id
          LEFT JOIN employees e ON e.employee_id = x.employee_id
          ORDER BY x.expense_id DESC`,
    cols: [
      c('expense_id', 'ID', 'int'),
      c('branch_name', 'Branch'),
      c('expense_category', 'Category'),
      c('amount', 'Amount', 'money'),
      c('expense_date', 'Date', 'date'),
      c('employee_name', 'Logged by'),
      c('description', 'Description')
    ]
  },

  maintenance: {
    label: 'Maintenance',
    group: 'Money',
    pk: 'maintenance_id',
    order: 'desc',
    sql: `SELECT m.maintenance_id, m.branch_id, b.branch_name,
                 p.pump_number, e.employee_name,
                 m.maintenance_date, m.maintenance_type,
                 m.description, m.cost, m.maintenance_status
          FROM maintenance m
          JOIN branches b ON b.branch_id = m.branch_id
          LEFT JOIN fuel_pumps p ON p.pump_id = m.pump_id
          LEFT JOIN employees e ON e.employee_id = m.employee_id
          ORDER BY m.maintenance_id DESC`,
    cols: [
      c('maintenance_id', 'ID', 'int'),
      c('branch_name', 'Branch'),
      c('pump_number', 'Pump'),
      c('maintenance_type', 'Type'),
      c('description', 'Description'),
      c('maintenance_date', 'Date', 'date'),
      c('cost', 'Cost', 'money'),
      c('maintenance_status', 'Status', 'badge')
    ]
  }
};

const TABLE_NAMES = Object.keys(TABLES);
const NUM = v => (v === null || v === undefined ? 0 : Number(v));

// ==========================================
// SERVER STARTUP & HEALTH CHECK
// ==========================================

// Main route
app.get('/', (req, res) => {
  res.status(200).send('PetroPulse Backend is Running Successfully!');
});

// API health check
app.get('/api/health', async (req, res) => {
  try {
    await pool.query('SELECT 1');

    res.status(200).json({
      status: 'success',
      message: 'PetroPulse API and MySQL are connected'
    });
  } catch (error) {
    console.error('Database connection error:', error.message);

    res.status(503).json({
      status: 'error',
      message: 'API is running, but database connection failed'
    });
  }
});

// Start Express server
app.listen(PORT, '0.0.0.0', () => {
  console.log(`PetroPulse server running on port ${PORT}`);
});
